# funes

[This article](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory) argues that SQL over raw agent sessions is the most effective memory. Intuitively, this makes sense to me. This is my trying it out in a simplish way that fits my workflow. 

A pi extension dumps all session events to a staging directory and the funes daemon inserts them into a duckdb file in batches. There is some extra internal complexity in the ingestion pipeline but to be honest this is unapologetically vibed. 

Then the agent just goes to town with duckdb when it has questions about the past. 

Named after Jorge Luis Borges's *Funes the Memorious*.

## Quick start

Requires Nix with flakes enabled (or Rust + `just`).

```sh
nix develop
just check      # cargo fmt, clippy, and e2e tests
just install    # builds release binary, installs ~/.local/bin/funes,
                # symlinks pi extension, and starts macOS launchd daemon
```

Individual recipes:

```sh
just build             # cargo build --release (bundles DuckDB 1.5.5)
just install-bin       # install release binary to ~/.local/bin/funes
just install-pi        # symlink pi-extension/funes.ts into ~/.pi/agent/extensions/
just install-daemon    # install and start ~/Library/LaunchAgents/com.funes.daemon.plist
just uninstall-daemon  # stop and remove the launchd daemon
just daemon-status     # inspect launchd status
```

## CLI

```sh
funes daemon [--interval 5] [--once]
funes ingest [file]                  # copy NDJSON from stdin or file into inbox/
funes note "<text>" [--source ...] [--session-id ...] [--workspace ...] [--workspace-parent ...] [--title ...] [--tag ...]
funes query "<sql>"                  # read-only SQL against funes.duckdb (JSONL stdout)
funes rebuild                        # rebuild funes.write.duckdb and funes.duckdb from archive/
```

Set `FUNES_DATA_DIR` (or pass `--data-dir`) to override `~/.local/share/funes`.

## Input format (NDJSON)

Producers drop `.ndjson` files into `$FUNES_DATA_DIR/inbox/` (write a dot-prefixed temp file, `fsync`, and atomically `rename` to `<name>.ndjson`). Max line length is 4 MiB. Unknown top-level fields are rejected.

```json
{
  "id": "sess-1:e42:0",
  "source": "pi",
  "session_id": "sess-1",
  "seq": 42000,
  "ts": "2026-12-05T19:05:00Z",
  "workspace": "/Users/you/work/repo-a",
  "workspace_parent": "/Users/you/work",
  "role": "assistant",
  "kind": "message",
  "tool_name": null,
  "tool_call_id": null,
  "text": "The searchable plain text...",
  "meta": { "model": "claude-fable-5-2", "parent_id": "e41" }
}
```

- **Required:** `id`, `source`, `session_id`, `seq` (`i64`), `ts` (RFC3339, stored as UTC `TIMESTAMP`), `kind`.
- **Optional:** `workspace`, `workspace_parent` (caller-provided peer-project grouping), `role`, `tool_name`, `tool_call_id`, `text` (default `""`), `meta` (default `{}`).
- **Idempotency:** Primary key is `(source, id)` with `ON CONFLICT DO NOTHING`.
- **Conventions:** `role` in `user | assistant | tool | system`; `kind` in `message | thinking | tool_call | tool_result | compaction | note`; `seq` ordered as `line * 1000 + block` for multi-block turns.
- **Invalid lines:** Clean inbox files are deleted after staging; files with invalid lines still have their valid lines staged and are renamed to `*.rejected`.

## Query schema

### Table `events`

`id`, `source`, `session_id`, `seq`, `ts` (UTC `TIMESTAMP`), `workspace`, `workspace_parent`, `role`, `kind`, `tool_name`, `tool_call_id`, `text` (capped at 102,400 chars in DuckDB; full text preserved in `archive/`), `meta` (`JSON`). Primary key: `(source, id)`.

### View `sessions`

Derived from `events` (`GROUP BY source, session_id`):
`source`, `session_id`, `workspace`, `workspace_parent`, `started_at`, `ended_at`, `event_count`, `message_count`, `title` (first user message, up to 200 chars).

### Table macros

Named arguments use DuckDB's `:=` syntax.

- `grep(q, ws := NULL, ws_parent := NULL, src := NULL, only_messages := false, lim := 50)` — case-insensitive substring search across `events`, returning centered previews around the match.
- `read_session(src, sid, from_seq := NULL, to_seq := NULL, max_chars := 500)` — ordered `events` window `(seq, id)` with `tool_result` previews bounded by `max_chars`.

### Example queries

```sh
# Search across peer repos
funes query "SELECT * FROM grep('oauth', ws_parent := '/Users/you/work', only_messages := true, lim := 15)"

# Browse recent sessions in a project
funes query "SELECT * FROM sessions WHERE workspace = '/Users/you/work/repo-a' ORDER BY ended_at DESC LIMIT 20"

# Read a session window
funes query "SELECT * FROM read_session('pi', '<session_id>', from_seq := 0, to_seq := 50000)"

# List saved manual notes
funes query "SELECT ts, workspace, meta->>'title' AS title, text FROM events WHERE kind = 'note' ORDER BY ts DESC LIMIT 20"
```

## Pi extension

`pi-extension/funes.ts` integrates `funes` with [pi](https://github.com/earendil-works/pi):

- Captures `user`, `assistant` (`message`, `thinking`, `tool_call`), `tool_result`, `bashExecution`, `compaction`, `branch_summary`, and `custom_message` entries atomically into `inbox/` (skipping `system` prompt dumps and `funes_query` / `funes_note` calls).
- Registers `funes_query` (wraps `funes query`, caps output at 30 KB) and `funes_note` (saves a `kind = 'note'` event attached to the current session and workspace).

## Data directory layout

```text
~/.local/share/funes/
├── funes.duckdb         # Published read-only snapshot (atomically replaced)
├── funes.write.duckdb   # Private writer database
├── funes.lock           # Single-instance writer lock
├── daemon.log           # launchd stdout/stderr
├── inbox/               # Incoming *.ndjson files
├── staging/             # Segments awaiting DuckDB commit
└── archive/             # Committed lossless NDJSON segments
```

## License

MIT
