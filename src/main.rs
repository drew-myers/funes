use chrono::Utc;
use clap::{Parser, Subcommand};
use funes::daemon;
use funes::db;
use funes::event::Event;
use funes::paths::{self, DataPaths};
use serde_json::{Map, Value};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process;
use std::time::Duration;

#[derive(Parser)]
#[command(name = "funes", about = "Lossless local event-log and search daemon")]
struct Cli {
    /// Override FUNES_DATA_DIR (default: ~/.local/share/funes)
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the single-threaded inbox -> DuckDB -> snapshot daemon
    Daemon {
        /// Poll interval in seconds
        #[arg(long, default_value_t = 5)]
        interval: u64,

        /// Run a single sweep/flush/publish cycle and exit
        #[arg(long)]
        once: bool,
    },

    /// Atomically drop NDJSON events from stdin or a file into inbox/
    Ingest {
        /// Optional input NDJSON file (defaults to stdin)
        file: Option<PathBuf>,
    },

    /// Emit a manual note event (kind = "note") into inbox/
    Note {
        /// Note text
        text: String,

        /// Producer name
        #[arg(long, default_value = "manual")]
        source: String,

        /// Session ID to attach the note to
        #[arg(long, default_value = "notes")]
        session_id: String,

        /// Optional workspace / project path
        #[arg(long)]
        workspace: Option<String>,

        /// Optional parent directory / peer-project grouping
        #[arg(long)]
        workspace_parent: Option<String>,

        /// Optional note title (stored in meta.title)
        #[arg(long)]
        title: Option<String>,

        /// Optional tags (repeatable, stored in meta.tags)
        #[arg(long = "tag")]
        tags: Vec<String>,

        /// Optional explicit event ID
        #[arg(long)]
        id: Option<String>,
    },

    /// Execute read-only SQL against the published funes.duckdb (JSONL stdout)
    Query {
        /// SQL query to execute
        sql: String,
    },

    /// Rebuild funes.write.duckdb and published snapshot from archive/*.ndjson
    Rebuild,
}

fn write_inbox_reader<R: Read>(paths: &DataPaths, mut reader: R) -> Result<(), String> {
    paths.ensure_dirs()?;
    let name = format!(
        "in-{:016}-{}.ndjson",
        Utc::now().timestamp_millis(),
        process::id()
    );
    paths::atomic_write(&paths.inbox_dir(), &name, |out| {
        io::copy(&mut reader, out)
            .map(|_| ())
            .map_err(|err| format!("failed to write inbox file: {err}"))
    })?;
    Ok(())
}

fn run_cli(cli: Cli) -> Result<(), String> {
    let paths = DataPaths::resolve(cli.data_dir)?;

    match cli.command {
        Command::Daemon { interval, once } => {
            if once {
                daemon::run_once(&paths)
            } else {
                daemon::run_forever(&paths, Duration::from_secs(interval))
            }
        }
        Command::Ingest { file } => match file {
            Some(src) => {
                let reader = File::open(&src)
                    .map_err(|err| format!("failed to open {}: {err}", src.display()))?;
                write_inbox_reader(&paths, reader)
            }
            None => write_inbox_reader(&paths, io::stdin().lock()),
        },
        Command::Note {
            text,
            source,
            session_id,
            workspace,
            workspace_parent,
            title,
            tags,
            id,
        } => {
            let ts = Utc::now();
            let seq = ts.timestamp_millis();
            let id = id.unwrap_or_else(|| {
                format!(
                    "note-{}-{}",
                    ts.timestamp_nanos_opt().unwrap_or(seq),
                    process::id()
                )
            });

            let mut meta = Map::new();
            if let Some(title) = title {
                meta.insert("title".to_string(), Value::String(title));
            }
            if !tags.is_empty() {
                meta.insert(
                    "tags".to_string(),
                    Value::Array(tags.into_iter().map(Value::String).collect()),
                );
            }

            let ev = Event {
                id,
                source,
                session_id,
                seq,
                ts,
                workspace,
                workspace_parent,
                role: Some("assistant".to_string()),
                kind: "note".to_string(),
                tool_name: None,
                tool_call_id: None,
                text,
                meta: Value::Object(meta),
            };
            let mut payload = serde_json::to_vec(&ev)
                .map_err(|err| format!("failed to serialize note: {err}"))?;
            payload.push(b'\n');

            paths.ensure_dirs()?;
            let name = format!(
                "in-{:016}-{}.ndjson",
                Utc::now().timestamp_millis(),
                process::id()
            );
            paths::atomic_write(&paths.inbox_dir(), &name, |out| {
                out.write_all(&payload)
                    .map_err(|err| format!("failed to write note: {err}"))
            })?;
            Ok(())
        }
        Command::Query { sql } => db::query_to_stdout(&paths, &sql),
        Command::Rebuild => {
            let count = db::rebuild(&paths)?;
            eprintln!("funes: rebuilt database from {count} archived segment(s)");
            Ok(())
        }
    }
}

fn main() {
    let cli = Cli::parse();
    if let Err(err) = run_cli(cli) {
        eprintln!("funes: {err}");
        process::exit(1);
    }
}
