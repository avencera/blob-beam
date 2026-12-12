//! The upload journal: what a multipart upload must remember to resume after the process dies
//!
//! One JSON file per upload lives in the [`StateDir`] (never next to the source, which may be
//! read-only), named by a BLAKE3 of the endpoint, bucket, key, the source's canonical path and
//! its range (or "whole file", so a file that changed length still finds its old upload). A lock file beside it (the journal itself is replaced by rename, so it cannot
//! carry the lock) is held with a non-blocking `flock` for the whole upload, so a second
//! invocation of the same upload fails at once.
//!
//! The record binds everything the multipart upload depends on ([`Binding`]); any difference
//! in a later run abandons the old upload. Its [`Stage`] moves `Creating` (written before
//! `CreateMultipartUpload` is sent, so a lost reply can be cleaned up), `Initiated` (written
//! with the upload ID before any part is sent, then with part acknowledgments about once a
//! second), `Completing` (written before `CompleteMultipartUpload` is sent), and is removed once
//! the outcome is settled. The stage transitions are written with fsync of the file and its
//! directory; files are owner-only, since an upload ID is a capability

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use eyre::{Result, WrapErr, bail, eyre};
use serde::{Deserialize, Serialize};

use crate::checksum::Crc64Nvme;
use crate::s3proto::{ETag, PartNumber, S3Timestamp, UploadId};
use crate::source::S3Endpoint;
use crate::state::{AtomicWrite, write_atomic};
use crate::types::Blake3Hex;
use crate::upload::digest::{ContentDigest, PartHash};
use crate::upload::file::FileIdentity;
use crate::upload::limits::{ChecksumMode, Overwrite, PartPlan, PayloadSigning, Provider};
use crate::upload::metadata::{ObjectMetadata, WriteMarker};
use crate::upload::target::S3ObjectTarget;
use crate::upload::{PreparedUpload, UploadJob};
use crate::workfile::{LockedFile, open_locked};

/// The journal format version
const JOURNAL_VERSION: u32 = 1;

/// The suffix of a journal file
const JOURNAL_SUFFIX: &str = ".json";

/// The suffix of a journal's lock file
const LOCK_SUFFIX: &str = ".lock";

/// The BLAKE3 key-derivation context journal names are made with
const NAME_CONTEXT: &str = "blob-beam 2026-12-01 upload journal name v1";

/// The BLAKE3 key-derivation context a source path is recorded with; a digest, since a Unix
/// path need not be UTF-8
const SOURCE_CONTEXT: &str = "blob-beam 2026-12-01 upload journal source path v1";

/// The directory upload journals live in, made absolute when parsed
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateDir(PathBuf);

impl StateDir {
    /// `path`, made absolute against the current directory; the directory is created
    /// (owner-only) when the first journal is written
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if path.as_os_str().is_empty() {
            bail!("the state directory must not be empty");
        }
        Ok(Self(std::path::absolute(path).wrap_err_with(|| {
            format!("resolving the state directory {}", path.display())
        })?))
    }

    /// `$XDG_STATE_HOME/blob-beam/uploads`, or `~/.local/state/blob-beam/uploads` when
    /// `XDG_STATE_HOME` is unset or relative (the XDG spec ignores relative values)
    pub fn user_default() -> Result<Self> {
        Self::from_env(|name| std::env::var_os(name).map(PathBuf::from))
    }

    /// [`StateDir::user_default`] with the environment read through `var`
    pub fn from_env(var: impl Fn(&str) -> Option<PathBuf>) -> Result<Self> {
        let base = match var("XDG_STATE_HOME").filter(|path| path.is_absolute()) {
            Some(state) => state,
            None => var("HOME")
                .filter(|home| home.is_absolute())
                .ok_or_else(|| {
                    eyre!("neither XDG_STATE_HOME nor HOME is an absolute path; pass a state directory")
                })?
                .join(".local/state"),
        };
        Ok(Self(base.join("blob-beam").join("uploads")))
    }

    /// The directory
    pub fn path(&self) -> &Path {
        &self.0
    }

    /// The multipart uploads journals in this directory hold, for telling them apart from
    /// uploads nobody here will resume, including journals still creating theirs (no upload ID
    /// yet); unreadable journals are skipped
    pub fn journaled_uploads(&self) -> Result<Vec<JournaledUpload>> {
        let entries = match fs::read_dir(&self.0) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => {
                return Err(err).wrap_err_with(|| format!("listing {}", self.0.display()));
            }
        };
        let mut uploads = Vec::new();
        for entry in entries {
            let path = entry?.path();
            if !path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(JOURNAL_SUFFIX))
            {
                continue;
            }
            let Loaded::Record(record) = read_record(&path) else {
                continue;
            };
            uploads.push(JournaledUpload {
                upload_id: record.stage.upload_id().cloned(),
                endpoint: record.binding.endpoint,
                bucket: record.binding.bucket,
                key: record.binding.key,
                journal: path,
            });
        }
        Ok(uploads)
    }
}

/// A multipart upload a journal in the [`StateDir`] holds
#[derive(Clone)]
pub struct JournaledUpload {
    /// The endpoint, as [`endpoint_label`] writes it
    pub endpoint: String,
    /// The bucket
    pub bucket: String,
    /// The key
    pub key: String,
    upload_id: Option<UploadId>,
    /// The journal file
    pub journal: PathBuf,
}

impl JournaledUpload {
    /// The upload ID, a capability; `None` while the journal's run is creating its upload, when
    /// any upload of the key may turn out to be its
    pub fn upload_id(&self) -> Option<&UploadId> {
        self.upload_id.as_ref()
    }

    /// Whether this journal may own `upload_id` of `key` at the endpoint labelled `endpoint`
    /// (see [`endpoint_label`]) in `bucket`
    pub fn owns(&self, endpoint: &str, bucket: &str, key: &str, upload_id: &UploadId) -> bool {
        self.endpoint == endpoint
            && self.bucket == bucket
            && self.key == key
            && self.upload_id.as_ref().is_none_or(|own| own == upload_id)
    }
}

impl std::fmt::Debug for JournaledUpload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JournaledUpload")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("key", &self.key)
            .field("journal", &self.journal)
            .finish_non_exhaustive()
    }
}

/// How a journal names the endpoint: its URL, or `aws` for the default AWS endpoint (bucket
/// names are global there, so the region does not change which object a key names)
pub fn endpoint_label(endpoint: &S3Endpoint) -> String {
    endpoint
        .endpoint_url
        .as_ref()
        .map_or_else(|| "aws".to_string(), ToString::to_string)
}

/// The upload ID as journal text; [`UploadId`] itself has no serde, so it can't be logged by
/// accident
mod upload_id_text {
    use serde::{Deserialize, Deserializer, Serializer};

    use crate::s3proto::UploadId;

    pub(super) fn serialize<S: Serializer>(
        id: &UploadId,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(id.as_str())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<UploadId, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// The write condition, as the journal binds it
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum OverwriteBinding {
    Always,
    IfAbsent,
    IfMatch(ETag),
}

impl From<&Overwrite> for OverwriteBinding {
    fn from(overwrite: &Overwrite) -> Self {
        match overwrite {
            // the skip check runs before the upload, which then sends no condition, exactly
            // like `Always`: either mode resumes the other's journaled upload
            Overwrite::Always | Overwrite::IfChecksumDiffers => Self::Always,
            Overwrite::IfAbsent => Self::IfAbsent,
            Overwrite::IfMatch(etag) => Self::IfMatch(etag.clone()),
        }
    }
}

/// Everything a multipart upload's parts and Complete depend on; a later run resumes the
/// journaled upload only when all of it is equal
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    endpoint: String,
    bucket: String,
    key: String,
    provider: Provider,
    /// A digest of the canonical source path
    source: Blake3Hex,
    offset: u64,
    len: u64,
    identity: FileIdentity,
    part_size: u64,
    parts: u16,
    checksum: ChecksumMode,
    payload: PayloadSigning,
    digest: ContentDigest,
    metadata: Blake3Hex,
    overwrite: OverwriteBinding,
}

impl Binding {
    pub(crate) fn of(
        prepared: &PreparedUpload,
        plan: &PartPlan,
        payload: PayloadSigning,
        metadata: &ObjectMetadata,
    ) -> Self {
        let job = &prepared.job;
        let spec = prepared.kind.s3();
        Self {
            endpoint: endpoint_label(&spec.target.endpoint),
            bucket: spec.target.bucket.to_string(),
            key: spec.target.key.to_string(),
            provider: spec.target.provider.into(),
            source: source_digest(job.source.canonical_path()),
            offset: job.source.offset(),
            len: job.source.len(),
            identity: job.source.identity(),
            part_size: plan.part_size(),
            parts: plan.count(),
            checksum: spec.checksum,
            payload,
            digest: job.digest.clone(),
            metadata: metadata.fingerprint(),
            overwrite: OverwriteBinding::from(&spec.overwrite),
        }
    }

    /// What differs from `saved`, in words, or `None` when the upload can resume
    pub(crate) fn difference(&self, saved: &Self) -> Option<&'static str> {
        let differs = [
            (
                (&self.endpoint, &self.bucket, &self.key)
                    != (&saved.endpoint, &saved.bucket, &saved.key),
                "the destination differs",
            ),
            (self.provider != saved.provider, "the provider differs"),
            (
                (&self.source, self.offset, self.len) != (&saved.source, saved.offset, saved.len),
                "the source range differs",
            ),
            (self.identity != saved.identity, "the source file changed"),
            (
                (self.part_size, self.parts) != (saved.part_size, saved.parts),
                "the part layout differs",
            ),
            (self.checksum != saved.checksum, "the checksum mode differs"),
            (self.payload != saved.payload, "payload signing differs"),
            (self.digest != saved.digest, "the digest mode differs"),
            (self.metadata != saved.metadata, "the user metadata differs"),
            (
                self.overwrite != saved.overwrite,
                "the overwrite condition differs",
            ),
        ];
        differs
            .into_iter()
            .find_map(|(differs, why)| differs.then_some(why))
    }
}

/// One acknowledged part
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PartRecord {
    pub(crate) number: PartNumber,
    pub(crate) etag: ETag,
    pub(crate) size: u64,
    pub(crate) crc64nvme: Option<Crc64Nvme>,
    pub(crate) blake3: Option<PartHash>,
    /// File-relative subtree hash for [`crate::upload::WholeFileDigestMode::Report`]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) file_blake3: Option<PartHash>,
}

/// When `CreateMultipartUpload` attempts were sent, from the first to the last: an upload a lost
/// reply left was initiated inside it (up to clock skew)
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateWindow {
    first: S3Timestamp,
    last: S3Timestamp,
}

impl CreateWindow {
    /// A window of one attempt sent at `at`
    pub(crate) fn at(at: S3Timestamp) -> Self {
        Self {
            first: at,
            last: at,
        }
    }

    /// This window with one more attempt sent at `at`
    pub(crate) fn and(self, at: S3Timestamp) -> Self {
        Self {
            first: self.first.min(at),
            last: self.last.max(at),
        }
    }

    /// Whether an upload initiated at `initiated` (on the store's clock, which may be off by
    /// up to `slack`) may have come from one of these attempts
    pub(crate) fn may_have_created(&self, initiated: S3Timestamp, slack: Duration) -> bool {
        initiated >= self.first.saturating_sub(slack)
            && initiated <= self.last.saturating_add(slack)
    }
}

/// Every part of a plan, each as acknowledged: what a `CompleteMultipartUpload` may be sent
/// with. Only [`FullParts::of`] makes one, so an incomplete record can never be completed
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FullParts(Vec<PartRecord>);

impl FullParts {
    /// `parts` if they are exactly parts 1 to N of `plan`, in order, each of its planned size,
    /// with a CRC exactly when `checksum` asks for one and a BLAKE3 hash exactly when `digest`
    /// does
    pub(crate) fn of(
        parts: Vec<PartRecord>,
        plan: &PartPlan,
        checksum: ChecksumMode,
        digest: &ContentDigest,
    ) -> Option<Self> {
        let complete = parts.len() == usize::from(plan.count())
            && plan.numbers().zip(&parts).all(|(number, part)| {
                part.number == number
                    && part.size == plan.range(number).1
                    && part.crc64nvme.is_some() == (checksum == ChecksumMode::Crc64Nvme)
                    && part.blake3.is_some() == digest.is_report()
            });
        complete.then_some(Self(parts))
    }

    pub(crate) fn into_vec(self) -> Vec<PartRecord> {
        self.0
    }
}

/// Where the upload stood when the journal was last written
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Stage {
    /// `CreateMultipartUpload` may have been sent during `attempts`, with no upload ID saved:
    /// a lost reply could have left an upload behind
    Creating { attempts: CreateWindow },
    /// The upload exists; `parts` were acknowledged. `orphans` is set while uploads a lost
    /// Create reply may have left are still to be cleaned up
    Initiated {
        #[serde(with = "upload_id_text")]
        upload_id: UploadId,
        orphans: Option<CreateWindow>,
        parts: Vec<PartRecord>,
    },
    /// `CompleteMultipartUpload` may have been sent with these parts
    Completing {
        #[serde(with = "upload_id_text")]
        upload_id: UploadId,
        parts: Vec<PartRecord>,
    },
}

impl Stage {
    pub(crate) fn upload_id(&self) -> Option<&UploadId> {
        match self {
            Self::Creating { .. } => None,
            Self::Initiated { upload_id, .. } | Self::Completing { upload_id, .. } => {
                Some(upload_id)
            }
        }
    }

    /// When Create attempts whose replies may have been lost were sent
    pub(crate) fn orphans(&self) -> Option<CreateWindow> {
        match self {
            Self::Creating { attempts } => Some(*attempts),
            Self::Initiated { orphans, .. } => *orphans,
            Self::Completing { .. } => None,
        }
    }
}

/// The journal file's content
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    version: u32,
    pub(crate) binding: Binding,
    /// The write marker the upload's Create sent, so a later run can recognize the object
    pub(crate) marker: WriteMarker,
    pub(crate) stage: Stage,
}

impl Record {
    pub(crate) fn new(binding: Binding, marker: WriteMarker, stage: Stage) -> Self {
        Self {
            version: JOURNAL_VERSION,
            binding,
            marker,
            stage,
        }
    }
}

/// What reading a journal found
pub(crate) enum Loaded {
    Missing,
    /// A file that is not a journal of this version; nothing in it can be trusted
    Unreadable(String),
    Record(Box<Record>),
}

fn read_record(path: &Path) -> Loaded {
    let mut text = Vec::new();
    let read = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .and_then(|mut file| file.read_to_end(&mut text));
    match read {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Loaded::Missing,
        Err(err) => Loaded::Unreadable(format!("reading it failed: {err}")),
        Ok(_) => match serde_json::from_slice::<Record>(&text) {
            Ok(record) if record.version == JOURNAL_VERSION => Loaded::Record(Box::new(record)),
            Ok(record) => Loaded::Unreadable(format!("it is version {}", record.version)),
            Err(err) => Loaded::Unreadable(format!("it does not parse: {err}")),
        },
    }
}

/// An upload's journal, locked for as long as this value (and any save still writing) lives
pub(crate) struct Journal {
    path: PathBuf,
    lock_path: PathBuf,
    lock: Arc<LockedFile>,
}

impl Journal {
    /// Takes the lock of the journal for `job`, creating the state directory as needed; fails
    /// at once when another invocation holds it
    pub(crate) fn open(dir: &StateDir, prepared: &PreparedUpload) -> Result<Self> {
        let job = &prepared.job;
        let name = journal_name(&prepared.kind.s3().target, job);
        Self::named(
            dir,
            &name,
            &format!(
                "upload of {} to {}",
                job.source.path().display(),
                job.target
            ),
        )
    }

    pub(super) fn named(dir: &StateDir, name: &str, label: &str) -> Result<Self> {
        create_durably(dir.path())
            .wrap_err_with(|| format!("creating the state directory {}", dir.path().display()))?;
        let path = dir.path().join(format!("{name}{JOURNAL_SUFFIX}"));
        let lock_path = dir.path().join(format!("{name}{LOCK_SUFFIX}"));
        let lock = open_locked(&lock_path, label)?;
        Ok(Self {
            path,
            lock_path,
            lock: Arc::new(lock),
        })
    }

    /// The journal file
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn load(&self) -> Loaded {
        read_record(&self.path)
    }

    /// Writes `record` durably (temp file, fsync, rename, directory fsync) on the blocking
    /// pool; the write holds the lock until it finishes, so a run started after this one was
    /// dropped never has its journal replaced by an old snapshot
    pub(crate) async fn save(&self, record: &impl Serialize) -> Result<()> {
        let bytes = serde_json::to_vec(record)?;
        let path = self.path.clone();
        let lock = self.lock.clone();
        tokio::task::spawn_blocking(move || {
            let written = write_atomic(&path, &bytes, AtomicWrite::PrivateDurable);
            drop(lock);
            written.wrap_err_with(|| format!("writing the upload journal {}", path.display()))
        })
        .await
        .map_err(|err| eyre!("the journal write task failed: {err}"))?
    }

    /// Removes the journal and then its lock file, while still holding the lock; a waiter
    /// that locked the removed lock file sees it gone and locks a fresh one
    pub(crate) fn remove(&self) -> Result<()> {
        crate::engine::remove_if_exists(&self.path)?;
        crate::engine::remove_if_exists(&self.lock_path)?;
        Ok(())
    }
}

/// Creates `dir` and its missing ancestors owner-only, then syncs the parent of each one it
/// created, so a journal written into it survives a power loss with its directory
fn create_durably(dir: &Path) -> io::Result<()> {
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|ancestor| !ancestor.exists())
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    for created in missing.iter().rev() {
        if let Some(parent) = created.parent() {
            File::open(parent)?.sync_all()?;
        }
    }
    Ok(())
}

/// The digest a journal records a source path as
pub(super) fn source_digest(path: &Path) -> Blake3Hex {
    let mut hasher = blake3::Hasher::new_derive_key(SOURCE_CONTEXT);
    hasher.update(path.as_os_str().as_encoded_bytes());
    Blake3Hex::from_bytes(*hasher.finalize().as_bytes())
}

/// A BLAKE3 of the endpoint, bucket, key, canonical source path and range (or "whole file"),
/// as 64 hex digits
fn journal_name(target: &S3ObjectTarget, job: &UploadJob) -> String {
    let mut hasher = blake3::Hasher::new_derive_key(NAME_CONTEXT);
    let path = job.source.canonical_path().as_os_str().as_encoded_bytes();
    let endpoint = endpoint_label(&target.endpoint);
    for field in [
        endpoint.as_bytes(),
        target.bucket.as_str().as_bytes(),
        target.key.as_str().as_bytes(),
        path,
    ] {
        hasher.update(&(field.len() as u64).to_le_bytes());
        hasher.update(field);
    }
    if job.source.is_whole_file() {
        hasher.update(b"whole");
    } else {
        hasher.update(b"range");
        hasher.update(&job.source.offset().to_le_bytes());
        hasher.update(&job.source.len().to_le_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_every_planned_part_makes_full_parts() {
        let mib = 1 << 20;
        let plan = PartPlan::new(
            10 * mib + 3,
            crate::upload::PartSize::new(5 * mib).unwrap(),
            Provider::Aws,
        )
        .unwrap();
        let part = |number: u16, size: u64| PartRecord {
            number: PartNumber::new(number).unwrap(),
            etag: "\"e\"".parse().unwrap(),
            size,
            crc64nvme: Some(Crc64Nvme::from_u64(u64::from(number))),
            blake3: None,
            file_blake3: None,
        };
        let full = vec![part(1, 5 * mib), part(2, 5 * mib), part(3, 3)];
        let of = |parts: Vec<PartRecord>, checksum, digest: ContentDigest| {
            FullParts::of(parts, &plan, checksum, &digest).map(FullParts::into_vec)
        };
        assert_eq!(
            of(full.clone(), ChecksumMode::Crc64Nvme, ContentDigest::None),
            Some(full.clone())
        );
        // a missing tail, a gap, a wrong size, a missing CRC, a missing BLAKE3 hash
        assert_eq!(
            of(
                full[..2].to_vec(),
                ChecksumMode::Crc64Nvme,
                ContentDigest::None
            ),
            None
        );
        assert_eq!(
            of(
                vec![part(1, 5 * mib), part(3, 3), part(2, 5 * mib)],
                ChecksumMode::Crc64Nvme,
                ContentDigest::None
            ),
            None
        );
        assert_eq!(
            of(
                vec![part(1, 5 * mib), part(2, 5 * mib), part(3, 4)],
                ChecksumMode::Crc64Nvme,
                ContentDigest::None
            ),
            None
        );
        assert_eq!(
            of(full.clone(), ChecksumMode::None, ContentDigest::None),
            None
        );
        assert_eq!(
            of(full, ChecksumMode::Crc64Nvme, ContentDigest::Report),
            None
        );
    }

    #[test]
    fn create_windows_cover_their_attempts_and_the_clock_slack() {
        let at = |ms: u64| S3Timestamp::from_unix_millis(ms);
        let window = CreateWindow::at(at(100_000)).and(at(130_000));
        let slack = Duration::from_secs(60);
        assert!(window.may_have_created(at(40_000), slack));
        assert!(window.may_have_created(at(115_000), slack));
        assert!(window.may_have_created(at(190_000), slack));
        assert!(!window.may_have_created(at(39_999), slack));
        assert!(!window.may_have_created(at(190_001), slack));
    }

    #[test]
    fn state_dir_follows_xdg_then_home() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| PathBuf::from(value))
            }
        };
        assert_eq!(
            StateDir::from_env(env(&[("XDG_STATE_HOME", "/x/state"), ("HOME", "/h")]))
                .unwrap()
                .path(),
            Path::new("/x/state/blob-beam/uploads")
        );
        // a relative XDG_STATE_HOME is ignored, as the XDG spec says
        assert_eq!(
            StateDir::from_env(env(&[("XDG_STATE_HOME", "rel"), ("HOME", "/h")]))
                .unwrap()
                .path(),
            Path::new("/h/.local/state/blob-beam/uploads")
        );
        assert!(StateDir::from_env(env(&[])).is_err());
        assert!(StateDir::new("").is_err());
        assert!(StateDir::new("rel/dir").unwrap().path().is_absolute());
    }

    #[test]
    fn records_refuse_unknown_fields_and_keep_ids_out_of_debug() {
        let stage = Stage::Initiated {
            upload_id: "U-1".parse().unwrap(),
            orphans: None,
            parts: vec![PartRecord {
                number: PartNumber::FIRST,
                etag: "\"e\"".parse().unwrap(),
                size: 5,
                crc64nvme: Some(Crc64Nvme::from_u64(7)),
                blake3: None,
                file_blake3: None,
            }],
        };
        let json = serde_json::to_value(&stage).unwrap();
        assert_eq!(json["state"], "initiated");
        assert_eq!(json["upload_id"], "U-1");
        assert_eq!(
            serde_json::from_value::<Stage>(json.clone()).unwrap(),
            stage
        );
        let mut extra = json.clone();
        extra["surprise"] = serde_json::json!(1);
        assert!(serde_json::from_value::<Stage>(extra).is_err());
        let mut bad_part = json;
        bad_part["parts"][0]["number"] = serde_json::json!(0);
        assert!(serde_json::from_value::<Stage>(bad_part).is_err());
        assert!(!format!("{stage:?}").contains("U-1"));
    }
}
