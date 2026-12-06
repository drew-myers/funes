use crate::db::Index;
use crate::event::{MAX_LINE_BYTES, parse_event};
use crate::paths::{self, DataPaths};
use chrono::Utc;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

static SEGMENT_COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn run_once(paths: &DataPaths) -> Result<(), String> {
    let _lock = paths::acquire_lock(paths)?;
    let index = Index::open(paths.clone())?;
    index.publish()?;
    tick(&index)
}

pub fn run_forever(paths: &DataPaths, interval: Duration) -> Result<(), String> {
    let _lock = paths::acquire_lock(paths)?;
    let index = Index::open(paths.clone())?;
    index.publish()?;

    loop {
        if let Err(err) = tick(&index) {
            eprintln!("funes: tick error: {err}");
        }
        thread::sleep(interval);
    }
}

fn tick(index: &Index) -> Result<(), String> {
    sweep_inbox(index.paths())?;

    let pending = paths::sorted_ndjson_files(&index.paths().staging_dir())?;
    if pending.is_empty() {
        return Ok(());
    }

    let archived = ingest_and_archive(index, &pending)?;
    if archived > 0 {
        index.publish()?;
        if let Err(err) = compact_archive(&index.paths().archive_dir(), 64) {
            eprintln!("funes: archive compaction error: {err}");
        }
    }
    Ok(())
}

fn ingest_and_archive(index: &Index, pending: &[PathBuf]) -> Result<usize, String> {
    if index.ingest(pending).is_ok() {
        for seg in pending {
            archive_segment(index.paths(), seg)?;
        }
        return Ok(pending.len());
    }

    // Fallback: isolate poison segments one by one so valid segments still commit.
    let mut archived = 0usize;
    for seg in pending {
        match index.ingest(std::slice::from_ref(seg)) {
            Ok(()) => {
                archive_segment(index.paths(), seg)?;
                archived += 1;
            }
            Err(err) => {
                eprintln!(
                    "funes: quarantining poison segment {}: {err}",
                    seg.display()
                );
                let failed = unique_suffixed_path(seg, "failed");
                fs::rename(seg, &failed)
                    .map_err(|e| format!("failed to quarantine {}: {e}", seg.display()))?;
            }
        }
    }
    Ok(archived)
}

fn archive_segment(paths: &DataPaths, seg: &Path) -> Result<(), String> {
    let name = seg
        .file_name()
        .ok_or_else(|| format!("segment has no filename: {}", seg.display()))?;
    let dest = paths.archive_dir().join(name);
    fs::rename(seg, &dest).map_err(|err| format!("failed to archive {}: {err}", seg.display()))
}

pub fn compact_archive(archive_dir: &Path, threshold: usize) -> Result<usize, String> {
    let segs: Vec<PathBuf> = paths::sorted_ndjson_files(archive_dir)?
        .into_iter()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| name.starts_with("seg-"))
        })
        .collect();

    if segs.is_empty() || segs.len() < threshold {
        return Ok(0);
    }

    let ts = Utc::now().timestamp_millis();
    let seq = SEGMENT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!("compact-{ts:016}-{}-{seq:06}.ndjson", std::process::id());

    paths::atomic_write(archive_dir, &name, |out| {
        for seg in &segs {
            let mut file = File::open(seg)
                .map_err(|err| format!("failed to open {}: {err}", seg.display()))?;
            let copied = io::copy(&mut file, out)
                .map_err(|err| format!("failed to copy {}: {err}", seg.display()))?;
            if copied > 0 {
                let mut last = [0u8; 1];
                file.seek(SeekFrom::End(-1))
                    .and_then(|_| file.read_exact(&mut last))
                    .map_err(|err| format!("failed to read tail of {}: {err}", seg.display()))?;
                if last[0] != b'\n' {
                    out.write_all(b"\n")
                        .map_err(|err| format!("failed to write newline separator: {err}"))?;
                }
            }
        }
        Ok(())
    })?;

    for seg in &segs {
        if let Err(err) = fs::remove_file(seg) {
            eprintln!("funes: failed to remove compacted {}: {err}", seg.display());
        }
    }

    Ok(segs.len())
}

fn unique_suffixed_path(path: &Path, suffix: &str) -> PathBuf {
    let base = format!("{}.{suffix}", path.display());
    let candidate = PathBuf::from(&base);
    if !candidate.exists() {
        return candidate;
    }
    PathBuf::from(format!("{base}.{}", Utc::now().timestamp_millis()))
}

enum InboxOutcome {
    Clean,
    HadErrors,
}

fn stream_inbox_file<W: Write>(
    path: &Path,
    out: &mut W,
    staged: &mut usize,
) -> Result<InboxOutcome, String> {
    let file =
        File::open(path).map_err(|err| format!("failed to open {}: {err}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut line_no = 0usize;
    let mut had_errors = false;
    let mut buf = Vec::new();

    loop {
        buf.clear();
        let n = reader
            .by_ref()
            .take((MAX_LINE_BYTES + 1) as u64)
            .read_until(b'\n', &mut buf)
            .map_err(|err| format!("failed to read {}: {err}", path.display()))?;
        if n == 0 {
            break;
        }
        line_no += 1;

        let ended_with_newline = buf.last() == Some(&b'\n');
        let line_len = if ended_with_newline {
            buf.len() - 1
        } else {
            buf.len()
        };

        if line_len > MAX_LINE_BYTES {
            if !ended_with_newline {
                let _ = reader.skip_until(b'\n');
            }
            eprintln!(
                "funes: rejected {}:{} - line exceeds {} byte limit",
                path.display(),
                line_no,
                MAX_LINE_BYTES
            );
            had_errors = true;
            continue;
        }

        let raw = &buf[..line_len];
        if raw.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }

        match parse_event(raw) {
            Ok(ev) => {
                serde_json::to_writer(&mut *out, &ev)
                    .map_err(|err| format!("failed to serialize event: {err}"))?;
                out.write_all(b"\n")
                    .map_err(|err| format!("failed to write staging newline: {err}"))?;
                *staged += 1;
            }
            Err(err) => {
                eprintln!("funes: rejected {}:{} - {err}", path.display(), line_no);
                had_errors = true;
            }
        }
    }

    Ok(if had_errors {
        InboxOutcome::HadErrors
    } else {
        InboxOutcome::Clean
    })
}

fn sweep_inbox(paths: &DataPaths) -> Result<(), String> {
    let inbox_files = paths::sorted_ndjson_files(&paths.inbox_dir())?;
    if inbox_files.is_empty() {
        return Ok(());
    }

    let ts = Utc::now().timestamp_millis();
    let seq = SEGMENT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let seg_name = format!("seg-{ts:016}-{pid}-{seq:06}.ndjson");
    let tmp_seg = paths.staging_dir().join(format!(".{seg_name}.tmp"));

    let mut staged = 0usize;
    let mut dispositions: Vec<(PathBuf, InboxOutcome)> = Vec::new();

    let stage_result = (|| -> Result<(), String> {
        let file = File::create(&tmp_seg)
            .map_err(|err| format!("failed to create {}: {err}", tmp_seg.display()))?;
        let mut writer = BufWriter::new(file);

        for path in inbox_files {
            match stream_inbox_file(&path, &mut writer, &mut staged) {
                Ok(outcome) => dispositions.push((path, outcome)),
                Err(err) => eprintln!("funes: skipping {}: {err}", path.display()),
            }
        }

        let inner = writer
            .into_inner()
            .map_err(|err| format!("failed to flush staging segment: {err}"))?;
        if staged > 0 {
            inner
                .sync_data()
                .map_err(|err| format!("failed to fsync staging segment: {err}"))?;
        }
        Ok(())
    })();

    if let Err(err) = stage_result {
        let _ = fs::remove_file(&tmp_seg);
        return Err(err);
    }

    if staged > 0 {
        let final_seg = paths.staging_dir().join(&seg_name);
        fs::rename(&tmp_seg, &final_seg).map_err(|err| {
            let _ = fs::remove_file(&tmp_seg);
            format!("failed to finalize staging segment: {err}")
        })?;
    } else {
        let _ = fs::remove_file(&tmp_seg);
    }

    for (path, outcome) in dispositions {
        match outcome {
            InboxOutcome::Clean => {
                if let Err(err) = fs::remove_file(&path) {
                    eprintln!("funes: failed to remove {}: {err}", path.display());
                }
            }
            InboxOutcome::HadErrors => {
                let rejected = unique_suffixed_path(&path, "rejected");
                if let Err(err) = fs::rename(&path, &rejected) {
                    eprintln!("funes: failed to mark {} rejected: {err}", path.display());
                }
            }
        }
    }

    Ok(())
}
