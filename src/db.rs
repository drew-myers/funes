use crate::paths::{self, DataPaths};
use duckdb::{AccessMode, Config, Connection};
use std::fs::{self, File};
use std::path::{Path, PathBuf};

pub struct Index {
    conn: Connection,
    paths: DataPaths,
}

impl Index {
    pub fn open(paths: DataPaths) -> Result<Self, String> {
        let conn = open_and_init(&paths.write_db())?;
        Ok(Self { conn, paths })
    }

    pub fn paths(&self) -> &DataPaths {
        &self.paths
    }

    pub fn ingest(&self, files: &[PathBuf]) -> Result<(), String> {
        if files.is_empty() {
            return Ok(());
        }
        let sql = ingest_sql(files);
        self.conn
            .execute_batch(&sql)
            .map_err(|err| format!("failed to ingest segments: {err}"))
    }

    pub fn publish(&self) -> Result<(), String> {
        // Flush WAL into funes.write.duckdb so the cloned snapshot is self-contained.
        self.conn
            .execute_batch("CHECKPOINT;")
            .map_err(|err| format!("checkpoint failed: {err}"))?;
        publish_file(&self.paths.write_db(), &self.paths.published_db())
    }
}

fn open_and_init(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open(db_path)
        .map_err(|err| format!("failed to open {}: {err}", db_path.display()))?;
    init_schema(&conn)?;
    Ok(conn)
}

fn init_schema(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS events (
            id VARCHAR NOT NULL,
            source VARCHAR NOT NULL,
            session_id VARCHAR NOT NULL,
            seq BIGINT NOT NULL,
            ts TIMESTAMP NOT NULL,
            workspace VARCHAR,
            workspace_parent VARCHAR,
            role VARCHAR,
            kind VARCHAR NOT NULL,
            tool_name VARCHAR,
            tool_call_id VARCHAR,
            text VARCHAR NOT NULL,
            meta JSON,
            PRIMARY KEY (source, id)
        );

        CREATE OR REPLACE VIEW sessions AS
        SELECT
            source,
            session_id,
            arg_max(workspace, (seq, id)) FILTER (WHERE workspace IS NOT NULL) AS workspace,
            arg_max(workspace_parent, (seq, id)) FILTER (WHERE workspace_parent IS NOT NULL) AS workspace_parent,
            min(ts) AS started_at,
            max(ts) AS ended_at,
            count(*) AS event_count,
            count(*) FILTER (WHERE kind = 'message') AS message_count,
            arg_min(left(text, 200), (seq, id)) FILTER (
                WHERE kind = 'message' AND role = 'user' AND length(trim(text)) > 0
            ) AS title
        FROM events
        GROUP BY source, session_id;

        CREATE OR REPLACE MACRO grep(
            q,
            ws := NULL,
            ws_parent := NULL,
            src := NULL,
            only_messages := false,
            lim := 50
        ) AS TABLE
        SELECT
            id,
            source,
            session_id,
            seq,
            ts,
            workspace,
            workspace_parent,
            role,
            kind,
            tool_name,
            substring(text, greatest(1, instr(lower(text), lower(q)) - 80), 300) AS preview
        FROM events
        WHERE contains(lower(text), lower(q))
          AND (ws IS NULL OR workspace = ws)
          AND (ws_parent IS NULL OR workspace_parent = ws_parent)
          AND (src IS NULL OR source = src)
          AND (NOT only_messages OR kind IN ('message', 'compaction', 'note'))
        ORDER BY ts DESC, seq DESC, id DESC
        LIMIT lim;

        CREATE OR REPLACE MACRO read_session(
            src,
            sid,
            from_seq := NULL,
            to_seq := NULL,
            max_chars := 500
        ) AS TABLE
        SELECT
            id,
            seq,
            ts,
            role,
            kind,
            tool_name,
            tool_call_id,
            CASE
                WHEN kind = 'tool_result' AND max_chars IS NOT NULL AND length(text) > max_chars
                THEN left(text, max_chars) || '...[truncated]'
                ELSE text
            END AS text,
            meta
        FROM events
        WHERE source = src
          AND session_id = sid
          AND (from_seq IS NULL OR seq >= from_seq)
          AND (to_seq IS NULL OR seq <= to_seq)
        ORDER BY seq ASC, id ASC;
        "#,
    )
    .map_err(|err| format!("failed to initialize schema: {err}"))
}

fn ingest_sql(files: &[PathBuf]) -> String {
    let file_list = files
        .iter()
        .map(|p| format!("'{}'", p.to_string_lossy().replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");

    format!(
        r#"
        INSERT INTO events BY NAME
        SELECT * REPLACE (
            left(text, 102400) AS text,
            coalesce(meta, '{{}}'::JSON) AS meta
        )
        FROM read_json(
            [{file_list}],
            format = 'newline_delimited',
            columns = {{
                id: 'VARCHAR',
                source: 'VARCHAR',
                session_id: 'VARCHAR',
                seq: 'BIGINT',
                ts: 'TIMESTAMP',
                workspace: 'VARCHAR',
                workspace_parent: 'VARCHAR',
                role: 'VARCHAR',
                kind: 'VARCHAR',
                tool_name: 'VARCHAR',
                tool_call_id: 'VARCHAR',
                text: 'VARCHAR',
                meta: 'JSON'
            }}
        )
        ON CONFLICT (source, id) DO NOTHING;
        "#
    )
}

fn publish_file(src: &Path, dest: &Path) -> Result<(), String> {
    let parent = dest
        .parent()
        .ok_or_else(|| format!("destination has no parent: {}", dest.display()))?;
    let tmp = parent.join(format!(".funes.duckdb.tmp.{}", std::process::id()));

    // On macOS/APFS, std::fs::copy uses fclonefileat (instant CoW clone) and falls back otherwise.
    let res = (|| {
        fs::copy(src, &tmp).map_err(|err| format!("failed to clone snapshot: {err}"))?;
        File::open(&tmp)
            .and_then(|f| f.sync_data())
            .map_err(|err| format!("failed to fsync snapshot: {err}"))?;
        fs::rename(&tmp, dest).map_err(|err| format!("failed to publish snapshot: {err}"))
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

pub fn rebuild(paths: &DataPaths) -> Result<usize, String> {
    let _lock = paths::acquire_lock(paths)?;
    let archive_files = paths::sorted_ndjson_files(&paths.archive_dir())?;

    let tmp_db = paths
        .root
        .join(format!(".funes.rebuild.{}.duckdb", std::process::id()));
    let tmp_wal = paths
        .root
        .join(format!(".funes.rebuild.{}.duckdb.wal", std::process::id()));
    let _ = fs::remove_file(&tmp_db);
    let _ = fs::remove_file(&tmp_wal);

    let build = (|| {
        let conn = open_and_init(&tmp_db)?;
        if !archive_files.is_empty() {
            let sql = ingest_sql(&archive_files);
            conn.execute_batch(&sql)
                .map_err(|err| format!("rebuild ingest failed: {err}"))?;
        }
        conn.execute_batch("CHECKPOINT;")
            .map_err(|err| format!("rebuild checkpoint failed: {err}"))?;
        drop(conn);

        // Publish snapshot first, then swap the fresh write DB cleanly over any old/corrupt file.
        publish_file(&tmp_db, &paths.published_db())?;
        let _ = fs::remove_file(paths.root.join("funes.write.duckdb.wal"));
        fs::rename(&tmp_db, paths.write_db())
            .map_err(|err| format!("failed to replace write db: {err}"))?;
        Ok(archive_files.len())
    })();

    if build.is_err() {
        let _ = fs::remove_file(&tmp_db);
        let _ = fs::remove_file(&tmp_wal);
    }
    build
}

pub fn query_to_stdout(paths: &DataPaths, sql: &str) -> Result<(), String> {
    let trimmed = sql
        .trim()
        .trim_end_matches(|c: char| c.is_whitespace() || c == ';')
        .trim();
    if trimmed.is_empty() {
        return Err("empty SQL query".to_string());
    }

    let db_path = paths.published_db();
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .map_err(|err| format!("failed to configure read-only DuckDB: {err}"))?;
    let conn = Connection::open_with_flags(&db_path, config)
        .map_err(|err| format!("failed to open {}: {err}", db_path.display()))?;

    // Trailing newline before `)` keeps trailing `-- comments` in user SQL from swallowing `)`.
    conn.execute_batch(&format!(
        "COPY (\n{trimmed}\n) TO '/dev/stdout' (FORMAT json);"
    ))
    .map_err(|err| format!("query failed: {err}"))
}
