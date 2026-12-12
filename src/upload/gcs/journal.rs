//! Durable XML upload intent and generation-specific ownership

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use eyre::{Result, ensure, eyre};
use serde::{Deserialize, Serialize};

use super::{Crc32c, GcsObjectTarget, GcsWritePolicy, Generation, WriteMarker, WritePrecondition};
use crate::gcs::{GcsBucketName, GcsBucketTarget, GcsKey};
use crate::s3proto::{ETag, PartNumber, S3Timestamp, UploadId};
use crate::types::Blake3Hex;
use crate::upload::digest::PartHash;
use crate::upload::journal::{Journal, source_digest};
use crate::upload::session::SessionInit;
use crate::upload::{ContentDigest, FileIdentity, PartPlan, Provider, StateDir, UploadSource};

fn hash(domain: &str, fields: &[&str]) -> Blake3Hex {
    let mut h = blake3::Hasher::new_derive_key(domain);
    for field in fields {
        h.update(&(field.len() as u64).to_le_bytes());
        h.update(field.as_bytes());
    }
    Blake3Hex::from_bytes(*h.finalize().as_bytes())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Fingerprint(pub(super) Blake3Hex);

impl Fingerprint {
    pub(super) fn of(target: &GcsObjectTarget, id: &UploadId) -> Self {
        let key = target.identity();
        Self(hash(
            "blob-beam GCS XML multipart ID v1",
            &[key.bucket.as_str(), key.object.as_str(), id.as_str()],
        ))
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    bucket: String,
    key: String,
    source: Blake3Hex,
    whole: bool,
    offset: u64,
    len: u64,
    identity: FileIdentity,
    policy: GcsWritePolicy,
    metadata: Blake3Hex,
    content: Blake3Hex,
    digest: ContentDigest,
    report: bool,
    file_tree: bool,
    part_size: u64,
    count: u16,
}

// scope the scan before parsing so an unreadable journal only blocks its own bucket
fn bucket_prefix(bucket: &str) -> String {
    format!(
        "gcs-{}-",
        hash("blob-beam GCS journal bucket v1", &[bucket])
    )
}

fn name(bucket: &str, key: &str, source: Blake3Hex, whole: bool, offset: u64, len: u64) -> String {
    let range = if whole {
        "whole".to_owned()
    } else {
        format!("{offset}+{len}")
    };
    let h = hash(
        "blob-beam GCS XML journal v1",
        &[bucket, key, &source.to_string(), &range],
    );
    format!("{}{h}", bucket_prefix(bucket))
}

pub(super) fn job_name(target: &GcsObjectTarget, source: &UploadSource) -> String {
    let id = target.identity();
    name(
        id.bucket.as_str(),
        id.object.as_str(),
        source_digest(source.canonical_path()),
        source.is_whole_file(),
        source.offset(),
        source.len(),
    )
}

impl Binding {
    pub(super) fn new(init: &SessionInit, plan: &super::Plan, layout: PartPlan) -> Self {
        let job = init.prepared.job();
        let source = &job.source;
        let id = plan.target.identity();
        Self {
            bucket: id.bucket.to_string(),
            key: id.object.to_string(),
            source: source_digest(source.canonical_path()),
            whole: source.is_whole_file(),
            offset: source.offset(),
            len: source.len(),
            identity: source.identity(),
            policy: plan.policy,
            metadata: init.metadata.fingerprint(),
            content: hash(
                "blob-beam GCS content properties v1",
                &init
                    .metadata
                    .1
                    .iter()
                    .flat_map(|(k, v)| [k.names().0, v.as_str()])
                    .collect::<Vec<_>>(),
            ),
            digest: job.digest.clone(),
            report: job.digest.is_report() || init.uploader.config().gcs_sidecars.is_some(),
            file_tree: init.whole_tree.is_some(),
            part_size: layout.part_size(),
            count: layout.count(),
        }
    }
    fn name(&self) -> String {
        name(
            &self.bucket,
            &self.key,
            self.source,
            self.whole,
            self.offset,
            self.len,
        )
    }
    fn staged(&self) -> bool {
        matches!(
            self.policy,
            GcsWritePolicy::Write(
                WritePrecondition::IfAbsent | WritePrecondition::IfGenerationMatch(_)
            )
        )
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Part {
    pub number: PartNumber,
    pub size: u64,
    pub etag: ETag,
    pub crc: Crc32c,
    pub digest: Option<PartHash>,
    pub file_digest: Option<PartHash>,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum Owned {
    Upload(Fingerprint),
    FinalizingStage(Fingerprint),
    Stage(Generation),
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum Commit {
    Direct(Fingerprint),
    Compose(Generation),
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum Decision {
    Confirmed(Generation),
    Conflict,
    Failed,
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "state",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum Phase {
    Planned,
    Initiating,
    Sending(Fingerprint),
    Finalizing(Fingerprint),
    VerifyingStage(Generation),
    Staged(Generation),
    Publishing(Generation),
    Settling(Commit),
    Unknown(Commit),
    CleanupPending(Owned, Decision),
    Closed(Decision),
}

impl Phase {
    pub(super) fn fingerprint(self) -> Option<Fingerprint> {
        match self {
            Self::Sending(f)
            | Self::Finalizing(f)
            | Self::Settling(Commit::Direct(f))
            | Self::Unknown(Commit::Direct(f))
            | Self::CleanupPending(Owned::FinalizingStage(f), _)
            | Self::CleanupPending(Owned::Upload(f), _) => Some(f),
            _ => None,
        }
    }
}

#[derive(Serialize, Deserialize)]
enum Format {
    GcsXmlCrc32cV1,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    format: Format,
    binding: Binding,
    pub marker: WriteMarker,
    pub initiated: S3Timestamp,
    pub phase: Phase,
    pub parts: BTreeMap<PartNumber, Part>,
}

impl Record {
    pub(super) fn new(binding: Binding) -> Self {
        Self {
            format: Format::GcsXmlCrc32cV1,
            binding,
            marker: WriteMarker::new(),
            initiated: S3Timestamp::now(),
            phase: Phase::Planned,
            parts: BTreeMap::new(),
        }
    }
    pub(super) fn matches(&self, binding: &Binding) -> bool {
        self.binding == *binding
    }
    pub(super) fn key(&self) -> &str {
        &self.binding.key
    }
    pub(super) fn name(&self) -> String {
        self.binding.name()
    }
    pub(super) fn staged(&self) -> bool {
        self.binding.staged()
    }
    pub(super) fn xml(&self, bucket: &GcsBucketTarget) -> Result<GcsObjectTarget> {
        ensure!(
            bucket.bucket().as_str() == self.binding.bucket,
            "wrong journal bucket"
        );
        let key = if self.staged() {
            let key = format!(".blob-beam-tmp/{}/0", self.marker);
            ensure!(key != self.key(), "invalid GCS staging destination");
            key.parse()?
        } else {
            self.key().parse()?
        };
        Ok(bucket.object(key))
    }
    pub(super) fn proof(&self) -> Result<(u64, Crc32c)> {
        ensure!(
            self.parts.len() == usize::from(self.binding.count),
            "incomplete GCS multipart coverage"
        );
        let mut crc = Crc32c::of(&[]);
        let mut len = 0;
        for part in self.parts.values() {
            crc = crc.combine(part.crc, part.size);
            len += part.size;
        }
        ensure!(len == self.binding.len, "GCS multipart length mismatch");
        Ok((len, crc))
    }
    fn parse(bytes: &[u8], path: &Path) -> Result<Self> {
        let r: Self = serde_json::from_slice(bytes).map_err(|_| eyre!("invalid GCS journal"))?;
        let b = &r.binding;
        let _: GcsBucketName = b.bucket.parse()?;
        let _: GcsKey = b.key.parse()?;
        ensure!(
            path.file_stem().and_then(|s| s.to_str()) == Some(&r.name()),
            "GCS journal name mismatch"
        );
        let uuid = r.marker.as_str().as_bytes();
        ensure!(
            uuid[14] == b'4' && matches!(uuid[19], b'8' | b'9' | b'a' | b'b'),
            "invalid GCS operation marker"
        );
        ensure!(
            b.offset
                .checked_add(b.len)
                .is_some_and(|end| end <= b.identity.size)
                && (!b.whole || (b.offset == 0 && b.len == b.identity.size)),
            "invalid GCS source range"
        );
        let layout = PartPlan::with_exact_part_size(b.len, b.part_size, Provider::Gcs)?;
        ensure!(
            layout.count() == b.count
                && (!(b.report || b.file_tree) || b.part_size.is_power_of_two())
                && (!b.file_tree || b.offset.is_multiple_of(b.part_size)),
            "invalid GCS part layout"
        );
        for (&n, p) in &r.parts {
            ensure!(
                n == p.number
                    && n.get() <= b.count
                    && layout.range(n).1 == p.size
                    && b.report == p.digest.is_some()
                    && b.file_tree == p.file_digest.is_some(),
                "invalid GCS journal part"
            );
        }
        match r.phase {
            Phase::Planned | Phase::Initiating => {
                ensure!(r.parts.is_empty(), "unexpected GCS parts")
            }
            Phase::Sending(_)
            | Phase::CleanupPending(Owned::Upload(_), Decision::Failed)
            | Phase::Closed(Decision::Failed) => {}
            phase => {
                r.proof()?;
                let valid = match phase {
                    Phase::VerifyingStage(_)
                    | Phase::Staged(_)
                    | Phase::Publishing(_)
                    | Phase::CleanupPending(Owned::FinalizingStage(_), Decision::Failed)
                    | Phase::CleanupPending(Owned::Stage(_), _)
                    | Phase::Closed(Decision::Conflict) => r.staged(),
                    Phase::Settling(c) | Phase::Unknown(c) => {
                        matches!(c, Commit::Compose(_)) == r.staged()
                    }
                    Phase::Finalizing(_) | Phase::Closed(Decision::Confirmed(_)) => true,
                    _ => false,
                };
                ensure!(valid, "incompatible GCS journal phase");
            }
        }
        Ok(r)
    }
    pub(super) fn read(path: &Path) -> Result<Option<Self>> {
        match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
        {
            Ok(mut file) => {
                let mut data = Vec::new();
                std::io::Read::read_to_end(&mut file, &mut data)?;
                Self::parse(&data, path).map(Some)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    pub(super) fn has_obligation(dir: &StateDir, name: &str) -> Result<bool> {
        if !dir.path().join(format!("{name}.json")).try_exists()? {
            return Ok(false);
        }
        // only a locked, unstarted plan can be discarded before switching methods
        let lock = Journal::named(dir, name, "GCS multipart upload")?;
        if Self::read(lock.path())?.is_some_and(|r| r.phase != Phase::Planned) {
            return Ok(true);
        }
        lock.remove()?;
        Ok(false)
    }

    pub(super) fn list(dir: &StateDir, bucket: &GcsBucketName) -> Result<Vec<Self>> {
        let entries = match fs::read_dir(dir.path()) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let prefix = bucket_prefix(bucket.as_str());
        let mut records = Vec::new();
        for entry in entries {
            let path = entry?.path();
            if path
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.starts_with(&prefix) && s.ends_with(".json"))
                && let Some(r) = Self::read(&path)?
                && r.binding.bucket == bucket.as_str()
            {
                records.push(r);
            }
        }
        Ok(records)
    }
    pub(super) async fn persist(&mut self, lock: &Journal, phase: Phase) -> Result<()> {
        self.phase = phase;
        lock.save(self).await
    }
    pub(super) async fn close(&mut self, lock: &Journal, result: Decision) -> Result<()> {
        self.persist(lock, Phase::Closed(result)).await?;
        lock.remove()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gcs_auth::GcsAuth;
    use crate::upload::{MAX_PART_SIZE, MIN_PART_SIZE};

    #[test]
    fn xml_limits_and_ordered_full_checksum() -> Result<()> {
        let size = MIN_PART_SIZE;
        assert_eq!(
            PartPlan::with_exact_part_size(10000 * size, size, Provider::Gcs)?.count(),
            10000
        );
        for (len, part) in [
            (10000 * size + 1, size),
            (size, size - 1),
            (size, MAX_PART_SIZE + 1),
        ] {
            assert!(PartPlan::with_exact_part_size(len, part, Provider::Gcs).is_err());
        }
        let bucket = GcsBucketTarget::new("bucket".parse()?, GcsAuth::Unsigned);
        let key = bucket.object("key".parse()?);
        let secret = rand::random::<u128>().to_string();
        let id = secret.parse()?;
        let f = Fingerprint::of(&key, &id);
        assert_eq!(f, Fingerprint::of(&key, &id));
        assert_ne!(f, Fingerprint::of(&bucket.object("other".parse()?), &id));
        assert_ne!(f, Fingerprint::of(&key, &"different".parse()?));
        assert!(!format!("{id:?} {f:?}").contains(&secret));
        let bytes = vec![21; size as usize + 13];
        let len = bytes.len() as u64;
        let mut r = Record::new(Binding {
            bucket: "bucket".into(),
            key: "key".into(),
            source: Blake3Hex::digest(b"path"),
            whole: true,
            offset: 0,
            len,
            identity: FileIdentity {
                dev: 1,
                ino: 2,
                size: len,
                mtime_ns: 3,
                ctime_ns: 4,
            },
            policy: GcsWritePolicy::Write(WritePrecondition::Unconditional),
            metadata: Blake3Hex::digest(b"metadata"),
            content: Blake3Hex::digest(b"content"),
            digest: ContentDigest::None,
            report: false,
            file_tree: false,
            part_size: size,
            count: 2,
        });
        r.phase = Phase::Finalizing(f);
        let path = std::path::PathBuf::from(format!("{}.json", r.name()));
        for (number, data) in [(2, &bytes[size as usize..]), (1, &bytes[..size as usize])] {
            let number = PartNumber::new(number).unwrap();
            r.parts.insert(
                number,
                Part {
                    number,
                    size: data.len() as u64,
                    etag: "opaque".parse()?,
                    crc: Crc32c::of(data),
                    digest: None,
                    file_digest: None,
                },
            );
            if r.parts.len() == 1 {
                assert!(Record::parse(&serde_json::to_vec(&r)?, &path).is_err());
            }
        }
        let encoded = serde_json::to_string(&r)?;
        assert!(!encoded.contains(&secret));
        let decoded = Record::parse(encoded.as_bytes(), &path)?;
        assert_eq!(decoded.proof()?, (len, Crc32c::of(&bytes)));
        assert_eq!(decoded.phase.fingerprint(), Some(f));
        r.parts.get_mut(&PartNumber::FIRST).unwrap().size -= 1;
        assert!(Record::parse(&serde_json::to_vec(&r)?, &path).is_err());
        r.binding.offset = u64::MAX;
        assert!(Record::parse(&serde_json::to_vec(&r)?, &path).is_err());
        Ok(())
    }
}
