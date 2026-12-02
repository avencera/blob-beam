//! Crash-safe resume state, `<dest>.blob-beam.state.json`
//!
//! Written atomically (temp file, fsync, rename) only after the `.blob-beam.part` data it
//! vouches for has been synced, so a listed chunk is always on disk. Only the holder of the
//! `.blob-beam.part` lock reads or writes it

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::digest::PartHash;
use crate::types::{Blake3Hex, RedactedUrl};

/// The resume state format version
const STATE_VERSION: u32 = 3;

/// A source label that can only be made from a [`RedactedUrl`], so the state file never holds a
/// signature or token
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SourceLabel(String);

impl std::fmt::Display for SourceLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&RedactedUrl> for SourceLabel {
    fn from(url: &RedactedUrl) -> Self {
        Self(url.to_string())
    }
}

/// The remote validators a resumed download must still match
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Validator {
    /// The `ETag`, quotes included
    pub etag: Option<String>,
    /// The `Last-Modified` value
    pub last_modified: Option<String>,
}

impl Validator {
    /// The `ETag` when it is strong (usable in `If-Match`)
    pub fn strong_etag(&self) -> Option<&str> {
        self.etag.as_deref().filter(|etag| !etag.starts_with("W/"))
    }

    /// Whether a saved validator identifies the same remote version; with neither an `ETag` nor
    /// a `Last-Modified` there is nothing to compare, so the answer is no
    pub fn same_version(&self, saved: &Validator) -> bool {
        match (&self.etag, &self.last_modified) {
            (Some(etag), _) => saved.etag.as_ref() == Some(etag),
            (None, Some(modified)) => {
                saved.etag.is_none() && saved.last_modified.as_ref() == Some(modified)
            }
            (None, None) => false,
        }
    }
}

/// One remote object a download reads: the whole file for an ordinary download, or one part of
/// a file assembled from several objects, in file order
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceRecord {
    /// The redacted source, for people reading the file
    pub source: SourceLabel,
    /// [`RedactedUrl::fingerprint`] of the source; a resume needs the same one
    pub source_fingerprint: Blake3Hex,
    /// The object's size
    pub size: u64,
    /// The object's validators
    pub validator: Validator,
}

impl SourceRecord {
    /// The record of `source`, `size` bytes long, at the version `validator` names
    pub fn new(source: &RedactedUrl, size: u64, validator: Validator) -> Self {
        Self {
            source: SourceLabel::from(source),
            source_fingerprint: source.fingerprint(),
            size,
            validator,
        }
    }
}

/// The on-disk resume record
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeState {
    /// Always 3; a version 2 record (one source, no chunk hashes) is read as one
    pub version: u32,
    /// The objects the file is made of, in order
    pub sources: Vec<SourceRecord>,
    /// The file's size, the sum of the sources' sizes
    pub total_size: u64,
    /// The chunk size the `completed` indices refer to
    pub chunk_size: u64,
    /// Completed chunk indices as sorted, inclusive `[first, last]` runs
    pub completed: Vec<[u64; 2]>,
    /// The BLAKE3 piece of each completed chunk, hashed in memory as its bytes arrived; a
    /// resumed download hashes each finished chunk again from disk and fetches one that no
    /// longer matches. Only downloads checked against a BLAKE3 keep them
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub chunk_hashes: BTreeMap<u64, PartHash>,
}

/// A version 2 record, which named one source and kept no chunk hashes
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StateV2 {
    source: SourceLabel,
    source_fingerprint: Blake3Hex,
    total_size: u64,
    chunk_size: u64,
    validator: Validator,
    completed: Vec<[u64; 2]>,
}

/// Just the version, read before the rest
#[derive(Deserialize)]
struct Versioned {
    version: u32,
}

impl ResumeState {
    /// A fresh record with nothing completed
    pub fn new(sources: Vec<SourceRecord>, chunk_size: u64) -> Self {
        Self {
            version: STATE_VERSION,
            total_size: sources.iter().map(|source| source.size).sum(),
            sources,
            chunk_size,
            completed: Vec::new(),
            chunk_hashes: BTreeMap::new(),
        }
    }

    /// Reads a record without following a symlink, reading a version 2 record as a version 3
    /// one without chunk hashes; any read or parse failure counts as no usable state
    pub fn load(path: &Path) -> Option<Self> {
        let mut text = Vec::new();
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .ok()?
            .read_to_end(&mut text)
            .ok()?;
        let Versioned { version } = serde_json::from_slice(&text).ok()?;
        match version {
            STATE_VERSION => serde_json::from_slice(&text).ok(),
            2 => {
                let mut value: serde_json::Value = serde_json::from_slice(&text).ok()?;
                value.as_object_mut()?.remove("version");
                let old: StateV2 = serde_json::from_value(value).ok()?;
                Some(Self {
                    version: STATE_VERSION,
                    sources: vec![SourceRecord {
                        source: old.source,
                        source_fingerprint: old.source_fingerprint,
                        size: old.total_size,
                        validator: old.validator,
                    }],
                    total_size: old.total_size,
                    chunk_size: old.chunk_size,
                    completed: old.completed,
                    chunk_hashes: BTreeMap::new(),
                })
            }
            _ => None,
        }
    }

    /// Expands `completed` into one flag per chunk, or `None` when a run is out of range or
    /// out of order
    pub fn completed_flags(&self, chunk_count: u64) -> Option<Vec<bool>> {
        let mut flags = vec![false; usize::try_from(chunk_count).ok()?];
        let mut previous_end: Option<u64> = None;
        for &[first, last] in &self.completed {
            if first > last || last >= chunk_count || previous_end.is_some_and(|end| first <= end) {
                return None;
            }
            for flag in &mut flags[first as usize..=last as usize] {
                *flag = true;
            }
            previous_end = Some(last);
        }
        Some(flags)
    }

    /// Replaces `completed` with the runs of `flags`
    pub fn set_completed(&mut self, flags: &[bool]) {
        self.completed.clear();
        let mut start = None;
        for (index, &done) in flags.iter().enumerate() {
            match (done, start) {
                (true, None) => start = Some(index as u64),
                (false, Some(first)) => {
                    self.completed.push([first, index as u64 - 1]);
                    start = None;
                }
                _ => {}
            }
        }
        if let Some(first) = start {
            self.completed.push([first, flags.len() as u64 - 1]);
        }
    }

    /// Replaces `chunk_hashes` with the hash of every completed chunk that has one
    pub(crate) fn set_chunk_hashes(&mut self, flags: &[bool], hashes: &[Option<PartHash>]) {
        self.chunk_hashes = flags
            .iter()
            .zip(hashes)
            .enumerate()
            .filter_map(|(index, (&done, hash))| Some((index as u64, (*hash).filter(|_| done)?)))
            .collect();
    }

    /// Writes the record atomically: temp file, fsync, rename
    pub fn save_atomic(&self, path: &Path) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(self).map_err(io::Error::other)?;
        write_atomic(path, &bytes, AtomicWrite::Replace)
    }
}

/// How far [`write_atomic`] goes to make a write survive a crash
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AtomicWrite {
    /// Temp file (default mode), fsync, rename: the file is old or new, never torn
    Replace,
    /// [`AtomicWrite::Replace`] with an owner-only temp file, plus an fsync of the parent
    /// directory, so the rename itself is on disk when the call returns
    PrivateDurable,
}

/// Writes `bytes` to `<path>.tmp` without following a symlink, syncs it and renames it over
/// `path`
pub(crate) fn write_atomic(path: &Path, bytes: &[u8], how: AtomicWrite) -> io::Result<()> {
    let tmp = tmp_path(path);
    {
        let mut options = OpenOptions::new();
        options
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(libc::O_NOFOLLOW);
        if how == AtomicWrite::PrivateDurable {
            options.mode(0o600);
        }
        let mut file: File = options.open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    if how == AtomicWrite::PrivateDurable {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    PathBuf::from(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_runs_round_trip() {
        let url = RedactedUrl::parse("https://h/p?sig=SECRET").unwrap();
        let mut state = ResumeState::new(
            vec![SourceRecord::new(
                &url,
                100,
                Validator {
                    etag: Some("\"e\"".into()),
                    last_modified: None,
                },
            )],
            10,
        );
        assert_eq!(state.total_size, 100);
        let flags = [
            true, true, false, true, false, false, true, true, true, true,
        ];
        state.set_completed(&flags);
        assert_eq!(state.completed, vec![[0, 1], [3, 3], [6, 9]]);
        assert_eq!(state.completed_flags(10).unwrap(), flags);
        assert!(state.completed_flags(9).is_none());
        // only completed chunks keep their hashes
        let hash = crate::digest::PartTree::new(100, 1024)
            .unwrap()
            .hash_part(0, b"x");
        let mut hashes = vec![None; 10];
        hashes[1] = Some(hash);
        hashes[2] = Some(hash);
        state.set_chunk_hashes(&flags, &hashes);
        assert_eq!(state.chunk_hashes, BTreeMap::from([(1, hash)]));

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.blob-beam.state.json");
        state.save_atomic(&path).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(
            !text.contains("SECRET") && text.contains("https://h/p?<redacted>"),
            "{text}"
        );
        assert_eq!(ResumeState::load(&path).unwrap(), state);

        // a state file planted as a symlink is never read
        let link = dir.path().join("y.blob-beam.state.json");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(ResumeState::load(&link).is_none());
    }

    #[test]
    fn a_version_2_record_reads_as_one_source_without_chunk_hashes() {
        let url = RedactedUrl::parse("https://h/p").unwrap();
        let v2 = serde_json::json!({
            "version": 2,
            "source": "https://h/p",
            "source_fingerprint": url.fingerprint(),
            "total_size": 100,
            "chunk_size": 10,
            "validator": {"etag": "\"e\"", "last_modified": null},
            "completed": [[0, 3]],
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.blob-beam.state.json");
        fs::write(&path, v2.to_string()).unwrap();
        let state = ResumeState::load(&path).unwrap();
        assert_eq!(state.version, STATE_VERSION);
        assert_eq!(
            state.sources,
            vec![SourceRecord::new(
                &url,
                100,
                Validator {
                    etag: Some("\"e\"".into()),
                    last_modified: None,
                }
            )]
        );
        assert_eq!((state.total_size, state.chunk_size), (100, 10));
        assert_eq!(state.completed, vec![[0, 3]]);
        assert!(state.chunk_hashes.is_empty());

        // other versions, and a version 2 record with fields it never had, are no state
        for bad in [
            serde_json::json!({"version": 1}),
            serde_json::json!({"version": 4}),
            {
                let mut extra = v2.clone();
                extra["chunk_hashes"] = serde_json::json!({});
                extra
            },
        ] {
            fs::write(&path, bad.to_string()).unwrap();
            assert!(ResumeState::load(&path).is_none(), "{bad}");
        }
    }

    #[test]
    fn validators_compare_by_etag_then_last_modified() {
        let etag = |value: &str| Validator {
            etag: Some(value.into()),
            last_modified: None,
        };
        assert!(etag("\"a\"").same_version(&etag("\"a\"")));
        assert!(!etag("\"a\"").same_version(&etag("\"b\"")));
        let modified = Validator {
            etag: None,
            last_modified: Some("x".into()),
        };
        assert!(modified.same_version(&modified));
        assert!(!Validator::default().same_version(&Validator::default()));
        assert_eq!(etag("W/\"a\"").strong_etag(), None);
    }
}
