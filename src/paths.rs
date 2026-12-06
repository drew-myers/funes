use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct DataPaths {
    pub root: PathBuf,
}

impl DataPaths {
    pub fn resolve(override_dir: Option<PathBuf>) -> Result<Self, String> {
        let root = match override_dir {
            Some(dir) => dir,
            None => match env::var("FUNES_DATA_DIR") {
                Ok(val) if !val.trim().is_empty() => PathBuf::from(val),
                _ => {
                    let home = env::var("HOME")
                        .map_err(|_| "HOME and FUNES_DATA_DIR are both unset".to_string())?;
                    PathBuf::from(home).join(".local/share/funes")
                }
            },
        };
        Ok(Self { root })
    }

    pub fn write_db(&self) -> PathBuf {
        self.root.join("funes.write.duckdb")
    }

    pub fn published_db(&self) -> PathBuf {
        self.root.join("funes.duckdb")
    }

    pub fn lock_file(&self) -> PathBuf {
        self.root.join("funes.lock")
    }

    pub fn inbox_dir(&self) -> PathBuf {
        self.root.join("inbox")
    }

    pub fn staging_dir(&self) -> PathBuf {
        self.root.join("staging")
    }

    pub fn archive_dir(&self) -> PathBuf {
        self.root.join("archive")
    }

    pub fn ensure_dirs(&self) -> Result<(), String> {
        [self.inbox_dir(), self.staging_dir(), self.archive_dir()]
            .into_iter()
            .try_for_each(|dir| {
                fs::create_dir_all(&dir)
                    .map_err(|err| format!("failed to create {}: {err}", dir.display()))
            })
    }
}

/// Acquire an exclusive non-blocking lock on `funes.lock`.
/// Separate from `funes.write.duckdb` because POSIX `fcntl` locks used by DuckDB
/// are released by any `close()` of the same file within the process (e.g. `fs::copy`).
pub fn acquire_lock(paths: &DataPaths) -> Result<File, String> {
    paths.ensure_dirs()?;
    let lock_path = paths.lock_file();
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|err| format!("failed to open {}: {err}", lock_path.display()))?;

    file.try_lock()
        .map_err(|err| format!("another funes writer holds {} ({err})", lock_path.display()))?;

    let _ = file.set_len(0);
    let _ = writeln!(file, "{}", std::process::id());
    Ok(file)
}

pub fn sorted_ndjson_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let entries =
        fs::read_dir(dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;

    let mut files = entries
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|name| !name.starts_with('.') && name.ends_with(".ndjson"))
        })
        .collect::<Vec<_>>();

    files.sort();
    Ok(files)
}

pub fn atomic_write<F>(dir: &Path, final_name: &str, write_fn: F) -> Result<PathBuf, String>
where
    F: FnOnce(&mut File) -> Result<(), String>,
{
    let tmp = dir.join(format!(".{final_name}.{}.tmp", std::process::id()));
    let dest = dir.join(final_name);

    let result = (|| {
        let mut file = File::create(&tmp)
            .map_err(|err| format!("failed to create {}: {err}", tmp.display()))?;
        write_fn(&mut file)?;
        file.sync_data()
            .map_err(|err| format!("failed to fsync {}: {err}", tmp.display()))?;
        Ok(())
    })();

    if let Err(err) = result {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }

    fs::rename(&tmp, &dest).map_err(|err| {
        let _ = fs::remove_file(&tmp);
        format!(
            "failed to rename {} to {}: {err}",
            tmp.display(),
            dest.display()
        )
    })?;
    Ok(dest)
}
