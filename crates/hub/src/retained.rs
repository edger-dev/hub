//! Optional durable on-disk store for opaque retained hub events.
//!
//! Stores `(topic -> latest opaque payload bytes, ts_unix_ms, publisher)` in a
//! versioned, length-prefixed binary format and writes atomically via
//! temporary file, `sync_all`, and rename. Never parses or decodes payload bytes.
//!
//! implements: 19983ca5288dc57fe00341ecd0dc00c1c97138a2312cd965a1b86acc9f2e01a8@4f23b5ddf579143ea18d609c2d070468bd37c0296c0d9b258e1437ed6c2861eb
//! implements: aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3@aa3484f52f58dd71c650397133044634215bf38956ae995480c83ba1e72bbdb3
//! task: 30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935@30f6771046b21273abadb70b7cc1230aef907f06b53bcedd4594abd8d6ccf935

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use hub_protocol::MAX_EVENT_PAYLOAD;

const MAGIC: &[u8; 8] = b"HUBRET01";
const FILENAME: &str = "retained.bin";
static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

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
    path: PathBuf,
}

impl RetainedStore {
    /// Open or initialize a retained store inside `dir`.
    pub fn open_dir(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        Ok(Self {
            path: dir.join(FILENAME),
        })
    }

    /// Path of the snapshot file managed by this store.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Load existing snapshots from this store, returning an empty map if the
    /// file does not exist yet.
    pub fn load(&self) -> io::Result<BTreeMap<String, RetainedEntry>> {
        match Self::load_file(&self.path) {
            Ok(entries) => Ok(entries),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(err) => Err(err),
        }
    }

    /// Atomically persist `entries` to this store's snapshot file.
    pub fn save(&self, entries: &BTreeMap<String, RetainedEntry>) -> io::Result<()> {
        Self::save_file(&self.path, entries)
    }

    /// Load a snapshot map from an explicit file path.
    pub fn load_file(path: impl AsRef<Path>) -> io::Result<BTreeMap<String, RetainedEntry>> {
        let bytes = std::fs::read(path)?;
        decode(&bytes)
    }

    /// Atomically save a snapshot map to an explicit file path via temp-file,
    /// `sync_all`, and rename.
    pub fn save_file(
        path: impl AsRef<Path>,
        entries: &BTreeMap<String, RetainedEntry>,
    ) -> io::Result<()> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let encoded = encode(entries)?;
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(FILENAME);
        let tmp_path = path.with_file_name(format!(".{file_name}.tmp.{pid}.{seq}"));

        let write_result = (|| -> io::Result<()> {
            let mut file = std::fs::File::create(&tmp_path)?;
            file.write_all(&encoded)?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(&tmp_path, path)?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        write_result
    }
}

fn encode(entries: &BTreeMap<String, RetainedEntry>) -> io::Result<Vec<u8>> {
    let count = u32::try_from(entries.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many retained entries"))?;
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&count.to_le_bytes());

    for (topic, entry) in entries {
        let topic_bytes = topic.as_bytes();
        let topic_len = u32::try_from(topic_bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "topic too long"))?;
        out.extend_from_slice(&topic_len.to_le_bytes());
        out.extend_from_slice(topic_bytes);

        out.extend_from_slice(&entry.ts_unix_ms.to_le_bytes());

        match &entry.publisher {
            Some(publisher) => {
                let pub_bytes = publisher.as_bytes();
                let pub_len = u32::try_from(pub_bytes.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "publisher too long")
                })?;
                out.push(1);
                out.extend_from_slice(&pub_len.to_le_bytes());
                out.extend_from_slice(pub_bytes);
            }
            None => {
                out.push(0);
            }
        }

        let payload_len = u32::try_from(entry.payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "payload too long"))?;
        out.extend_from_slice(&payload_len.to_le_bytes());
        out.extend_from_slice(&entry.payload);
    }

    Ok(out)
}

fn decode(mut input: &[u8]) -> io::Result<BTreeMap<String, RetainedEntry>> {
    let magic = read_exact(&mut input, MAGIC.len())?;
    if magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid retained snapshot magic header",
        ));
    }
    let count = read_u32(&mut input)? as usize;
    let mut entries = BTreeMap::new();

    for _ in 0..count {
        let topic_len = read_u32(&mut input)? as usize;
        let topic_bytes = read_exact(&mut input, topic_len)?;
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "retained topic is not UTF-8")
        })?;

        let ts_unix_ms = read_u64(&mut input)?;
        if ts_unix_ms == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "retained timestamp must be non-zero",
            ));
        }

        let has_publisher = read_u8(&mut input)?;
        let publisher = match has_publisher {
            0 => None,
            1 => {
                let pub_len = read_u32(&mut input)? as usize;
                let pub_bytes = read_exact(&mut input, pub_len)?;
                let publisher = String::from_utf8(pub_bytes.to_vec()).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "retained publisher is not UTF-8",
                    )
                })?;
                Some(publisher)
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid retained publisher flag",
                ));
            }
        };

        let payload_len = read_u32(&mut input)? as usize;
        if payload_len > MAX_EVENT_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "retained payload exceeds MAX_EVENT_PAYLOAD",
            ));
        }
        let payload = read_exact(&mut input, payload_len)?.to_vec();

        entries.insert(
            topic,
            RetainedEntry {
                payload,
                ts_unix_ms,
                publisher,
            },
        );
    }

    if !input.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes in retained snapshot",
        ));
    }

    Ok(entries)
}

fn read_exact<'a>(input: &mut &'a [u8], len: usize) -> io::Result<&'a [u8]> {
    if input.len() < len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated retained snapshot",
        ));
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}

fn read_u8(input: &mut &[u8]) -> io::Result<u8> {
    let bytes = read_exact(input, 1)?;
    Ok(bytes[0])
}

fn read_u32(input: &mut &[u8]) -> io::Result<u32> {
    let bytes = read_exact(input, 4)?;
    let array: [u8; 4] = bytes
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated u32"))?;
    Ok(u32::from_le_bytes(array))
}

fn read_u64(input: &mut &[u8]) -> io::Result<u64> {
    let bytes = read_exact(input, 8)?;
    let array: [u8; 8] = bytes
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated u64"))?;
    Ok(u64::from_le_bytes(array))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn binary_store_round_trips_opaque_bytes_and_rejects_corruption() {
        let dir = tempdir::TempDir::new("retained-unit").unwrap();
        let store = RetainedStore::open_dir(dir.path()).unwrap();
        assert!(store.load().unwrap().is_empty());

        let mut entries = BTreeMap::new();
        entries.insert(
            "fleet/a".to_string(),
            RetainedEntry {
                payload: vec![0x00, 0xff, 0xfe, 0x80, b'\n'],
                ts_unix_ms: 1_700_000_000_123,
                publisher: Some("node-a".to_string()),
            },
        );
        entries.insert(
            "fleet/b".to_string(),
            RetainedEntry {
                payload: b"plain".to_vec(),
                ts_unix_ms: 1_700_000_000_456,
                publisher: None,
            },
        );

        store.save(&entries).unwrap();
        assert_eq!(store.load().unwrap(), entries);

        // Overwrite with empty map (all deleted).
        let empty = BTreeMap::new();
        store.save(&empty).unwrap();
        assert!(store.load().unwrap().is_empty());

        // Corrupted magic header fails cleanly.
        assert!(decode(b"BADMAGIC\x00\x00\x00\x00").is_err());
        // Truncated payload fails cleanly.
        assert!(decode(b"HUBRET01\x01\x00\x00\x00").is_err());
        // Zero timestamp fails validation on decode.
        let mut zero_ts = BTreeMap::new();
        zero_ts.insert(
            "fleet/zero".to_string(),
            RetainedEntry {
                payload: b"x".to_vec(),
                ts_unix_ms: 0,
                publisher: None,
            },
        );
        let encoded_zero = encode(&zero_ts).unwrap();
        let err = decode(&encoded_zero).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
