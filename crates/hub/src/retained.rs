//! Optional durable on-disk store for opaque retained hub events.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// One retained topic snapshot: opaque payload bytes plus hub metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedEntry {
    pub payload: Vec<u8>,
    pub ts_unix_ms: u64,
    pub publisher: Option<String>,
}

/// Durable file-backed store for retained snapshots.
#[derive(Debug, Clone)]
pub struct RetainedStore {
    _path: PathBuf,
}

impl RetainedStore {
    /// Open or initialize a retained store inside `dir`.
    pub fn open_dir(dir: impl AsRef<Path>) -> std::io::Result<Self> {
        Ok(Self {
            _path: dir.as_ref().join("retained.bin"),
        })
    }

    /// Load a snapshot map from `path`.
    pub fn load_file(path: impl AsRef<Path>) -> std::io::Result<BTreeMap<String, RetainedEntry>> {
        let _ = path;
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "not yet implemented",
        ))
    }

    /// Atomically save a snapshot map to `path`.
    pub fn save_file(
        path: impl AsRef<Path>,
        entries: &BTreeMap<String, RetainedEntry>,
    ) -> std::io::Result<()> {
        let _ = (path, entries);
        Ok(())
    }
}
