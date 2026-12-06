use duckdb::{AccessMode, Config, Connection};
use funes::db::Index;
use funes::event::MAX_LINE_BYTES;
use funes::paths::{self, DataPaths};
use serde_json::{Value, json};
use std::fs;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use tempfile::TempDir;

struct Fixture {
    tmp: TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self {
            tmp: TempDir::new().expect("tempdir"),
        }
    }

    fn data_dir(&self) -> &Path {
        self.tmp.path()
    }

    fn run(&self, args: &[&str], stdin_bytes: &[u8]) -> Output {
        let mut child = Command::new(env!("CARGO_BIN_EXE_funes"))
            .env("FUNES_DATA_DIR", self.data_dir())
            // Isolate HOME so tests fail if DuckDB tries to use ~/.duckdb or fetch extensions.
            .env("HOME", self.data_dir())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn funes");

        child
            .stdin
            .take()
            .expect("stdin")
            .write_all(stdin_bytes)
            .expect("write stdin");

        child.wait_with_output().expect("wait funes")
    }

    fn run_ok(&self, args: &[&str], stdin_bytes: &[u8]) -> String {
        let out = self.run(args, stdin_bytes);
        assert!(
            out.status.success(),
            "funes {:?} failed:\nstdout: {}\nstderr: {}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn query(&self, sql: &str) -> Vec<Value> {
        let stdout = self.run_ok(&["query", sql], b"");
        stdout
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).expect("valid json line"))
            .collect()
    }
}

#[test]
fn ingest_query_macros_and_cap() {
    let f = Fixture::new();

    let huge_text = format!(
        "{}needle_past_500_chars{}",
        "x".repeat(600),
        "z".repeat(120_000)
    );
    let long_tool_output = "y".repeat(2_000);

    let batch = [
        json!({
            "id": "e1",
            "source": "pi",
            "session_id": "s1",
            "seq": 1000,
            "ts": "2026-12-05T10:00:00Z",
            "workspace": "/work/repo-a",
            "workspace_parent": "/work",
            "role": "user",
            "kind": "message",
            "text": "Fix oauth token refresh bug in auth middleware"
        })
        .to_string(),
        // Duplicate (source, id) ignored via ON CONFLICT DO NOTHING.
        json!({
            "id": "e1",
            "source": "pi",
            "session_id": "s1",
            "seq": 1000,
            "ts": "2026-12-05T10:00:00Z",
            "workspace": "/work/repo-a",
            "workspace_parent": "/work",
            "role": "user",
            "kind": "message",
            "text": "Fix oauth token refresh bug in auth middleware"
        })
        .to_string(),
        // Same raw id from another source does not collide.
        json!({
            "id": "e1",
            "source": "codex",
            "session_id": "s2",
            "seq": 1000,
            "ts": "2026-12-05T11:00:00+02:00",
            "workspace": "/work/repo-b",
            "workspace_parent": "/work",
            "role": "user",
            "kind": "message",
            "text": "Peer repo oauth check with E0277 and read_json"
        })
        .to_string(),
        json!({
            "id": "e2",
            "source": "pi",
            "session_id": "s1",
            "seq": 2000,
            "ts": "2026-12-05T10:01:00Z",
            "workspace": "/work/repo-a",
            "workspace_parent": "/work",
            "role": "tool",
            "kind": "tool_result",
            "tool_name": "bash",
            "tool_call_id": "tc1",
            "text": long_tool_output,
            "meta": {"exit_code": 0}
        })
        .to_string(),
        json!({
            "id": "e3",
            "source": "pi",
            "session_id": "s1",
            "seq": 3000,
            "ts": "2026-12-05T10:02:00Z",
            "workspace": "/work/repo-a",
            "workspace_parent": "/work",
            "role": "assistant",
            "kind": "message",
            "text": huge_text
        })
        .to_string(),
        "{not valid json".to_string(),
    ]
    .join("\n")
        + "\n";

    f.run_ok(&["ingest"], batch.as_bytes());
    f.run_ok(
        &[
            "note",
            "Always rotate refresh tokens on 401",
            "--source",
            "pi",
            "--workspace",
            "/work/repo-a",
            "--workspace-parent",
            "/work",
            "--title",
            "OAuth Gotcha",
            "--tag",
            "auth",
            "--tag",
            "oauth",
        ],
        b"",
    );
    f.run_ok(&["daemon", "--once"], b"");

    // Bad inbox file marked *.rejected; clean note inbox file removed.
    let inbox_entries: Vec<String> = fs::read_dir(f.data_dir().join("inbox"))
        .expect("read inbox")
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(inbox_entries.len(), 1);
    assert!(inbox_entries[0].ends_with(".ndjson.rejected"));

    // 4 valid events + 1 note = 5 events. Trailing semicolons and SQL comments work.
    let counts = f.query("SELECT count(*) AS n FROM events; ;");
    assert_eq!(counts[0]["n"], json!(5));
    let comment_counts = f.query("SELECT count(*) AS n FROM events -- trailing comment");
    assert_eq!(comment_counts[0]["n"], json!(5));

    // Offset timestamp normalized to UTC TIMESTAMP offline (no ICU needed).
    let ts_rows = f.query("SELECT ts FROM events WHERE source = 'codex' AND id = 'e1'");
    assert_eq!(ts_rows[0]["ts"], json!("2026-12-05 09:00:00"));

    // 102,400-char cap applied in DuckDB while full text stays in archive/.
    let lengths =
        f.query("SELECT length(text) AS len FROM events WHERE source = 'pi' AND id = 'e3'");
    assert_eq!(lengths[0]["len"], json!(102400));
    let archive_files: Vec<_> = fs::read_dir(f.data_dir().join("archive"))
        .expect("read archive")
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(archive_files.len(), 1);
    let archive_contents = fs::read_to_string(&archive_files[0]).expect("read archive");
    assert!(archive_contents.contains(&"z".repeat(120_000)));

    // Derived sessions view & workspace_parent grouping.
    let sessions = f.query(
        "SELECT source, session_id, title, event_count, message_count \
         FROM sessions WHERE workspace_parent = '/work' ORDER BY source, session_id",
    );
    let pi_s1 = sessions
        .iter()
        .find(|s| s["source"] == "pi" && s["session_id"] == "s1")
        .expect("pi s1");
    assert_eq!(
        pi_s1["title"],
        json!("Fix oauth token refresh bug in auth middleware")
    );
    assert_eq!(pi_s1["event_count"], json!(3));
    assert_eq!(pi_s1["message_count"], json!(2));

    // grep() slices snippet around late matches and supports code tokens + ws_parent.
    let late_hits = f.query("SELECT id, preview FROM grep('needle_past_500_chars')");
    assert_eq!(late_hits.len(), 1);
    assert!(
        late_hits[0]["preview"]
            .as_str()
            .unwrap()
            .contains("needle_past_500_chars")
    );

    let code_hits = f.query("SELECT source FROM grep('read_json', ws_parent := '/work')");
    assert_eq!(code_hits, vec![json!({"source": "codex"})]);

    // read_session() includes notes (epoch-ms seq) and truncates tool_result to exact length.
    let note_rows = f.query("SELECT kind FROM read_session('pi', 'notes')");
    assert_eq!(note_rows, vec![json!({"kind": "note"})]);

    let s1_rows = f.query("SELECT id, text FROM read_session('pi', 's1', max_chars := 50)");
    let tool_row = s1_rows.iter().find(|r| r["id"] == "e2").expect("e2");
    assert_eq!(
        tool_row["text"],
        json!(format!("{}...[truncated]", "y".repeat(50)))
    );
}

#[test]
fn lock_survives_publish_and_blocks_concurrent_writers() {
    let f = Fixture::new();
    let paths = DataPaths::resolve(Some(f.data_dir().to_path_buf())).expect("paths");
    let _lock = paths::acquire_lock(&paths).expect("acquire lock");
    let index = Index::open(paths.clone()).expect("open index");
    // Publish runs fs::copy on funes.write.duckdb; funes.lock must remain exclusively held.
    index.publish().expect("publish");

    let second_daemon = f.run(&["daemon", "--once"], b"");
    assert!(!second_daemon.status.success());

    let concurrent_rebuild = f.run(&["rebuild"], b"");
    assert!(!concurrent_rebuild.status.success());
}

#[test]
fn poison_segment_and_unreadable_inbox_do_not_block_valid_events() {
    let f = Fixture::new();
    let paths = DataPaths::resolve(Some(f.data_dir().to_path_buf())).expect("paths");
    paths.ensure_dirs().expect("dirs");

    // Pre-seed a poison staging segment DuckDB will reject on read_json.
    fs::write(
        paths.staging_dir().join("seg-000-poison.ndjson"),
        "{\"id\":\"bad\",\"source\":\"pi\",\"session_id\":\"s\",\"seq\":\"not_an_int\",\"ts\":\"2026-12-05T00:00:00Z\",\"kind\":\"message\",\"text\":\"x\"}\n",
    )
    .expect("write poison");

    // Unreadable inbox file should be skipped rather than stopping the tick.
    let unreadable = paths.inbox_dir().join("000-unreadable.ndjson");
    fs::write(&unreadable, "{}\n").expect("write unreadable");
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).expect("chmod 000");

    // Valid event alongside both hazards.
    f.run_ok(&["note", "valid event survives"], b"");
    f.run_ok(&["daemon", "--once"], b"");

    // Restore permissions so TempDir cleanup succeeds.
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644)).expect("chmod 644");

    let rows = f.query("SELECT text FROM events");
    assert_eq!(rows, vec![json!({"text": "valid event survives"})]);

    let staged: Vec<String> = fs::read_dir(paths.staging_dir())
        .expect("read staging")
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(staged, vec!["seg-000-poison.ndjson.failed"]);
}

#[test]
fn rebuild_into_fresh_db_and_startup_snapshot_repair() {
    let f = Fixture::new();
    f.run_ok(&["note", "alpha"], b"");
    f.run_ok(&["daemon", "--once"], b"");
    f.run_ok(&["note", "beta"], b"");
    f.run_ok(&["daemon", "--once"], b"");

    // Deleting published snapshot is repaired on next daemon startup even with an empty inbox.
    fs::remove_file(f.data_dir().join("funes.duckdb")).expect("remove published");
    f.run_ok(&["daemon", "--once"], b"");
    let rows = f.query("SELECT count(*) AS n FROM events");
    assert_eq!(rows[0]["n"], json!(2));

    // Deleting both DB files and running rebuild reconstructs everything from archive/.
    fs::remove_file(f.data_dir().join("funes.write.duckdb")).expect("remove write db");
    fs::remove_file(f.data_dir().join("funes.duckdb")).expect("remove published db");
    f.run_ok(&["rebuild"], b"");
    let rows = f.query("SELECT count(*) AS n FROM events");
    assert_eq!(rows[0]["n"], json!(2));
}

#[test]
fn snapshot_isolation_with_open_reader() {
    let f = Fixture::new();
    f.run_ok(&["note", "first"], b"");
    f.run_ok(&["daemon", "--once"], b"");

    let ro_cfg = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .expect("ro config");
    let old_reader =
        Connection::open_with_flags(f.data_dir().join("funes.duckdb"), ro_cfg).expect("open ro");

    f.run_ok(&["note", "second"], b"");
    f.run_ok(&["daemon", "--once"], b"");

    let old_count: i64 = old_reader
        .query_row("SELECT count(*) FROM events", [], |r| r.get(0))
        .expect("old count");
    assert_eq!(old_count, 1);
    drop(old_reader);

    let new_counts = f.query("SELECT count(*) AS n FROM events");
    assert_eq!(new_counts[0]["n"], json!(2));
}

#[test]
fn line_boundaries_and_validation() {
    let f = Fixture::new();

    // Build an event whose serialized JSON is exactly MAX_LINE_BYTES.
    let template = json!({
        "id": "exact",
        "source": "pi",
        "session_id": "s1",
        "seq": 1,
        "ts": "2026-12-05T10:00:00Z",
        "kind": "message",
        "text": ""
    })
    .to_string();
    let pad = MAX_LINE_BYTES - template.len();
    let exact_line = json!({
        "id": "exact",
        "source": "pi",
        "session_id": "s1",
        "seq": 1,
        "ts": "2026-12-05T10:00:00Z",
        "kind": "message",
        "text": "a".repeat(pad)
    })
    .to_string();
    assert_eq!(exact_line.len(), MAX_LINE_BYTES);

    let over_line = json!({
        "id": "over1",
        "source": "pi",
        "session_id": "s1",
        "seq": 2,
        "ts": "2026-12-05T10:00:00Z",
        "kind": "message",
        "text": "a".repeat(pad + 1)
    })
    .to_string();
    assert_eq!(over_line.len(), MAX_LINE_BYTES + 1);

    let leap_line = json!({
        "id": "leap",
        "source": "pi",
        "session_id": "s1",
        "seq": 3,
        "ts": "2026-12-31T23:59:60Z",
        "kind": "message",
        "text": "leap second"
    })
    .to_string();

    let unknown_field = json!({
        "id": "typo",
        "source": "pi",
        "session_id": "s1",
        "seq": 4,
        "ts": "2026-12-05T10:00:00Z",
        "kind": "message",
        "Text": "capital T typo"
    })
    .to_string();

    // Valid line at EOF without trailing newline, preceded by CRLF and blank lines.
    let eof_line = json!({
        "id": "eof",
        "source": "pi",
        "session_id": "s1",
        "seq": 5,
        "ts": "2026-12-05T10:00:00Z",
        "kind": "message",
        "text": "no trailing newline"
    })
    .to_string();

    let payload =
        format!("{exact_line}\n\r\n{over_line}\n{leap_line}\r\n{unknown_field}\n   \n{eof_line}");
    f.run_ok(&["ingest"], payload.as_bytes());
    f.run_ok(&["daemon", "--once"], b"");

    let ids = f.query("SELECT id FROM events ORDER BY seq");
    assert_eq!(ids, vec![json!({"id": "exact"}), json!({"id": "eof"})]);
}

#[test]
fn archive_compaction_merges_segments_and_rebuilds() {
    let f = Fixture::new();
    for label in ["one", "two", "three"] {
        f.run_ok(&["note", label], b"");
        f.run_ok(&["daemon", "--once"], b"");
    }

    let archive_dir = f.data_dir().join("archive");
    assert_eq!(paths::sorted_ndjson_files(&archive_dir).unwrap().len(), 3);

    // Below threshold is a no-op.
    assert_eq!(funes::daemon::compact_archive(&archive_dir, 4).unwrap(), 0);
    assert_eq!(paths::sorted_ndjson_files(&archive_dir).unwrap().len(), 3);

    // At threshold merges all seg-*.ndjson into one compact-*.ndjson.
    assert_eq!(funes::daemon::compact_archive(&archive_dir, 3).unwrap(), 3);
    let after = paths::sorted_ndjson_files(&archive_dir).unwrap();
    assert_eq!(after.len(), 1);
    assert!(
        after[0]
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("compact-")
    );

    // Rebuild from compacted archive restores all 3 events.
    fs::remove_file(f.data_dir().join("funes.write.duckdb")).expect("remove write db");
    fs::remove_file(f.data_dir().join("funes.duckdb")).expect("remove published db");
    f.run_ok(&["rebuild"], b"");
    let rows = f.query("SELECT text FROM events ORDER BY seq");
    assert_eq!(
        rows,
        vec![
            json!({"text": "one"}),
            json!({"text": "two"}),
            json!({"text": "three"}),
        ]
    );
}
