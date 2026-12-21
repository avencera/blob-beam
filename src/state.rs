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
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::checksum::Crc32c;
use crate::digest::PartHash;
use crate::gcs::{GcsSnapshot, Generation};
use crate::types::{Blake3Hex, RedactedUrl};

/// The resume state format version
const STATE_VERSION: u32 = 4;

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
#[serde(deny_unknown_fields)]
pub struct Validator {
    /// The `ETag`, quotes included
    pub etag: Option<String>,
    /// The `Last-Modified` value
    pub last_modified: Option<String>,
}

impl Validator {
    /// The `ETag` when it is strong (usable in `If-Match`)
    pub fn strong_etag(&self) -> Option<&str> {
        // If-Match also accepts a wildcard or a list, neither pins a single version
        let tag = self.etag.as_deref()?;
        let opaque = tag.strip_prefix('"')?.strip_suffix('"')?;
        opaque
            .bytes()
            .all(|b| b == b'!' || (b'#'..=b'~').contains(&b) || b >= 0x80)
            .then_some(tag)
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

/// Version evidence for a source, with the GCS generation optionally enriched by its snapshot
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SourceVersion<G = Generation> {
    /// HTTP validators
    Http(Validator),
    /// An immutable Cloud Storage generation
    Gcs(G),
}

/// The identity evidence kept for a stored Cloud Storage generation
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcsRecord {
    /// The generation that all ranges must match
    pub generation: Generation,
    /// The expected CRC of the complete object
    pub crc32c: Crc32c,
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
    /// The validators or generation and checksum for this object
    #[serde(alias = "validator")]
    pub version: SourceVersion<GcsRecord>,
}

impl SourceRecord {
    /// The record of `source`, `size` bytes long, at the version `validator` names
    pub fn new(source: &RedactedUrl, size: u64, validator: Validator) -> Self {
        Self {
            source: SourceLabel::from(source),
            source_fingerprint: source.fingerprint(),
            size,
            version: SourceVersion::Http(validator),
        }
    }

    pub(crate) fn gcs(source: &RedactedUrl, snapshot: &GcsSnapshot) -> Self {
        Self {
            source: source.into(),
            source_fingerprint: source.fingerprint(),
            size: snapshot.stored_size(),
            version: SourceVersion::Gcs(GcsRecord {
                generation: snapshot.generation(),
                crc32c: snapshot.crc32c(),
            }),
        }
    }

    /// The remote version guarded by a resume
    pub fn source_version(&self) -> SourceVersion {
        match &self.version {
            SourceVersion::Http(v) => SourceVersion::Http(v.clone()),
            SourceVersion::Gcs(record) => SourceVersion::Gcs(record.generation),
        }
    }
}

/// The on-disk resume record
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeState {
    /// Format version, upgraded on load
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
    /// Checksums of completed Cloud Storage spans in file order
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub chunk_crc32c: BTreeMap<u64, Crc32c>,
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
            chunk_crc32c: BTreeMap::new(),
        }
    }

    /// Reads a record without following symlinks and upgrades legacy HTTP validators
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
            STATE_VERSION | 3 => {
                let mut state: Self = serde_json::from_slice(&text).ok()?;
                if version == 3
                    && state
                        .sources
                        .iter()
                        .any(|s| matches!(s.version, SourceVersion::Gcs(_)))
                {
                    return None;
                }
                state.version = STATE_VERSION;
                Some(state)
            }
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
                        version: SourceVersion::Http(old.validator),
                    }],
                    total_size: old.total_size,
                    chunk_size: old.chunk_size,
                    completed: old.completed,
                    chunk_hashes: BTreeMap::new(),
                    chunk_crc32c: BTreeMap::new(),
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

/// Writes `bytes` to a unique temporary file beside `path` without following a symlink, syncs it
/// and renames it over `path`
pub(crate) fn write_atomic(path: &Path, bytes: &[u8], how: AtomicWrite) -> io::Result<()> {
    let (tmp, mut file) = create_unique_tmp(path, how)?;
    let result = (|| -> io::Result<()> {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, path)?;
        if how == AtomicWrite::PrivateDurable {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn create_unique_tmp(path: &Path, how: AtomicWrite) -> io::Result<(PathBuf, File)> {
    static NEXT_TMP: AtomicU64 = AtomicU64::new(0);
    let pid = std::process::id();
    loop {
        let seq = NEXT_TMP.fetch_add(1, Ordering::Relaxed);
        let tmp = tmp_path(path, pid, seq);
        let mut options = OpenOptions::new();
        options
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW);
        if how == AtomicWrite::PrivateDurable {
            options.mode(0o600);
        }
        match options.open(&tmp) {
            Ok(file) => return Ok((tmp, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
}

fn tmp_path(path: &Path, pid: u32, seq: u64) -> PathBuf {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    parent.join(format!(".blob-beam.{pid}.{seq}.tmp"))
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
    fn legacy_http_is_never_generation_evidence() {
        let url = RedactedUrl::parse("https://storage.googleapis.com/bucket/key").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy");
        fs::write(&path,serde_json::json!({"version":3,"total_size":10,"chunk_size":5,"completed":[[0,0]],"sources":[{"source":url.to_string(),"source_fingerprint":url.fingerprint(),"size":10,"validator":{"etag":"same"}}]}).to_string()).unwrap();
        let state = ResumeState::load(&path).unwrap();
        assert_eq!(
            state.sources[0].source_version(),
            SourceVersion::Http(Validator {
                etag: Some("same".into()),
                last_modified: None
            })
        );
        assert!(
            serde_json::from_str::<SourceVersion<GcsRecord>>(
                r#"{"generation":0,"crc32c":"AAAAAA=="}"#
            )
            .is_err()
        );
    }

    #[test]
    fn completion_runs_round_trip_and_reject_invalid_indices() {
        let mut state = ResumeState::new(Vec::new(), 1);
        for count in 0..=8 {
            for mask in 0..1u16 << count {
                let flags: Vec<_> = (0..count).map(|i| mask & (1 << i) != 0).collect();
                state.set_completed(&flags);
                assert_eq!(state.completed_flags(count), Some(flags));
                assert!(state.completed.windows(2).all(|w| w[0][1] + 1 < w[1][0]));
            }
        }
        state.completed = vec![[0, 0], [1, 2]];
        assert_eq!(state.completed_flags(3), Some(vec![true; 3]));
        for bad in [
            vec![[2, 1]],
            vec![[0, 3]],
            vec![[0, 1], [1, 2]],
            vec![[2, 2], [0, 0]],
        ] {
            state.completed = bad;
            assert_eq!(state.completed_flags(3), None);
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
        assert_eq!(etag("\"a,b\"").strong_etag(), Some("\"a,b\""));
        for malformed in ["*", "unquoted", "\"a\", \"b\"", "\"a b\"", "\""] {
            assert_eq!(etag(malformed).strong_etag(), None);
        }
    }

    #[test]
    fn concurrent_write_atomic_never_leaves_empty_or_torn_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("receipt.json");
        let payload = br#"{"generation":17,"crc32c":"AAAAAA==","blake3":"0000"}"#;
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let path = &path;
                scope.spawn(move || {
                    for _ in 0..40 {
                        write_atomic(path, payload, AtomicWrite::Replace).unwrap();
                        let got = fs::read(path).unwrap();
                        assert_eq!(got.as_slice(), payload);
                    }
                });
            }
        });
        let entries: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("receipt.json")]);

        // temp names stay bounded even for destinations at the 255-byte filename limit
        let max_name = format!("{}.blob-beam.state.json", "a".repeat(234));
        assert_eq!(max_name.len(), 255);
        let long_path = dir.path().join(&max_name);
        write_atomic(&long_path, payload, AtomicWrite::Replace).unwrap();
        assert_eq!(fs::read(&long_path).unwrap(), payload);
    }
}
