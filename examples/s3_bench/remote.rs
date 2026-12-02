//! The bucket side: one S3 context from the run's environment, listing, `HeadObject`,
//! `DeleteObject`, and the post-upload verification against the manifest

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use blob_beam::checksum::Crc64Nvme;
use blob_beam::engine::silent;
use blob_beam::retry::is_retryable_status;
use blob_beam::s3proto::ChecksumType;
use blob_beam::sigv4::{CredentialOrigin, S3Signer, load_credentials};
use blob_beam::source::{Addressing, BucketName, S3Auth, S3Endpoint, S3Key, S3Prefix};
use blob_beam::sync::{S3PrefixUrl, SyncFilter, list_objects};
use blob_beam::transport::{WriteBody, WriteMethod, WriteRequest};
use blob_beam::upload::{RemoteObjectInfo, S3ObjectTarget, StateDir, UploadConfig, Uploader};
use blob_beam::{FetchConfig, Fetcher, SourceResolver, Transport, TransportConfig};
use clap::{Args, ValueEnum};
use eyre::{Result, WrapErr, bail, eyre};
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};

use crate::tree::{ExpectedFile, ExpectedObject, FileSet, Manifest};
use crate::upload::{Digests, ReportedBlake3};

/// Where a run's objects go; credentials come from `AWS_ACCESS_KEY_ID`,
/// `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` only
#[derive(Args, Clone, Debug)]
pub struct S3Args {
    /// The bucket
    #[arg(long, env = "STAGE_BUCKET")]
    pub bucket: String,
    /// The bucket's region
    #[arg(long, env = "STAGE_REGION", default_value = "us-east-1")]
    pub region: String,
    /// Another S3 endpoint (a local MinIO for dry runs); AWS when unset
    #[arg(long, env = "BENCH_S3_ENDPOINT")]
    pub endpoint: Option<String>,
    /// Key prefix, ending in `/` (such as `staging/<run>/bb-c48/`)
    #[arg(long)]
    pub prefix: String,
}

/// An S3 client for one prefix
pub struct S3Context {
    /// Endpoint and auth
    pub resolver: SourceResolver,
    /// The bucket
    pub bucket: BucketName,
    /// The prefix
    pub prefix: S3Prefix,
    fetcher: Fetcher,
    uploader: Uploader,
}

impl S3Args {
    /// The endpoint and SigV4 auth; refuses to run unsigned
    pub fn resolver(&self) -> Result<SourceResolver> {
        let endpoint = S3Endpoint::new(self.endpoint.as_deref(), &self.region, Addressing::Auto)?;
        let Some((credentials, CredentialOrigin::Environment)) =
            load_credentials(&|name| std::env::var(name).ok(), None)?
        else {
            bail!("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set in the environment");
        };
        Ok(SourceResolver {
            s3_endpoint: endpoint,
            s3_auth: S3Auth::SigV4(Arc::new(S3Signer::new(credentials, self.region.clone()))),
            gcs_token: None,
        })
    }

    /// The prefix, checked to be a directory-style prefix
    pub fn prefix(&self) -> Result<S3Prefix> {
        if !self.prefix.ends_with('/') || self.prefix.len() < 2 {
            bail!("--prefix must be a non-empty prefix ending in '/'");
        }
        S3Prefix::directory(&self.prefix)
    }

    /// A context sharing one transport of `connections` requests
    pub fn context(&self, connections: usize) -> Result<S3Context> {
        let transport = Transport::new(TransportConfig {
            connections: connections.try_into()?,
            ..TransportConfig::default()
        })?;
        let state = std::env::temp_dir().join("s3-bench-head-state");
        let uploader = Uploader::with_transport(
            transport.clone(),
            UploadConfig::new(StateDir::new(state)?),
            blob_beam::upload::silent(),
        );
        Ok(S3Context {
            resolver: self.resolver()?,
            bucket: self.bucket.parse()?,
            prefix: self.prefix()?,
            fetcher: Fetcher::with_transport(transport, FetchConfig::default(), silent()),
            uploader,
        })
    }
}

impl S3Context {
    /// The target for `key` under the bucket (a full key)
    pub fn target(&self, key: &str) -> Result<S3ObjectTarget> {
        Ok(S3ObjectTarget::new(
            self.resolver.s3_endpoint.clone(),
            self.bucket.clone(),
            key.parse::<S3Key>()?,
            self.resolver.s3_auth.clone(),
        ))
    }

    /// Every object under the prefix: full key and size
    pub async fn list(&self) -> Result<Vec<(String, u64)>> {
        let listed = list_objects(
            &self.fetcher,
            &self.resolver,
            &S3PrefixUrl {
                bucket: self.bucket.clone(),
                prefix: self.prefix.clone(),
            },
            &SyncFilter::default(),
        )
        .await?;
        listed
            .into_iter()
            .map(|object| {
                let size = object
                    .size
                    .ok_or_else(|| eyre!("listing gave no size for {}", object.key))?;
                Ok((object.key, size))
            })
            .collect()
    }

    /// `HeadObject` in checksum mode
    pub async fn head(&self, key: &str) -> Result<Option<RemoteObjectInfo>> {
        self.uploader.head(&self.target(key)?).await
    }

    /// `DeleteObject`, retried on transient failures
    pub async fn delete(&self, key: &str) -> Result<()> {
        let url = self.target(key)?.url()?;
        let auth = self.resolver.s3_request_auth();
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let request = WriteRequest::new(WriteMethod::Delete, &url, &auth, WriteBody::empty());
            let reason = match self.uploader.transport().send_write(request).await {
                Ok(response) if response.status.is_success() => return Ok(()),
                Ok(response) if !is_retryable_status(response.status) => {
                    bail!("DELETE {key}: HTTP {}", response.status)
                }
                Ok(response) => format!("HTTP {}", response.status),
                Err(err) => format!("{err:?}"),
            };
            if attempt >= 6 {
                bail!("DELETE {key}: {reason} after {attempt} attempts");
            }
            tokio::time::sleep(Duration::from_millis(250 << attempt)).await;
        }
    }
}

/// How a run lays its objects out under its prefix
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Layout {
    /// spark-pm's staged format, as `upload` writes it: a file over the split threshold as
    /// `<name>.part-NNNN` objects, every object with its metadata
    #[default]
    Staged,
    /// One object per file at the file's own path, with no metadata, as the AWS CLI and
    /// s5cmd write a directory
    Whole,
}

/// `verify` arguments
#[derive(Args, Debug)]
pub struct VerifyArgs {
    /// The manifest `gen` wrote
    #[arg(long)]
    pub manifest: PathBuf,
    #[command(flatten)]
    pub s3: S3Args,
    /// The files the run uploaded
    #[arg(long, value_enum, default_value_t = FileSet::All)]
    pub files: FileSet,
    /// How the run laid them out
    #[arg(long, value_enum, default_value_t = Layout::Staged)]
    pub layout: Layout,
    /// HEAD every split part and every object over 64 MiB, and every Nth other object
    #[arg(long, default_value_t = 40)]
    pub sample_every: usize,
    /// Check the listing's keys and sizes only, with no `HeadObject` (for a source prefix whose
    /// downloads are then checked against the manifest's BLAKE3)
    #[arg(long)]
    pub list_only: bool,
    /// Requests at once
    #[arg(long, default_value_t = 64)]
    pub concurrency: usize,
    /// The digests the upload attached; with `none` or `report`, every sampled HEAD of a staged
    /// object must carry the manifest's CRC-64/NVME instead of `blake3` and `whole-blake3`. A
    /// whole layout takes only `none`
    #[arg(long, value_enum, default_value_t = Digests::Blake3)]
    pub digests: Digests,
    /// The `upload` result of a `--digests report` run: every object's and split file's
    /// reported BLAKE3 must match the manifest
    #[arg(long)]
    pub upload: Option<PathBuf>,
    /// Where the JSON result goes (stdout too)
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// What `verify` found
#[derive(Debug, Default, Serialize)]
pub struct VerifyReport {
    /// The prefix checked
    pub prefix: String,
    /// The files checked
    pub files: FileSet,
    /// Their layout
    pub layout: Layout,
    /// Objects the manifest expects
    pub expected: usize,
    /// Objects the listing shows
    pub listed: usize,
    /// Expected bytes
    pub expected_bytes: u64,
    /// Listed bytes
    pub listed_bytes: u64,
    /// Expected but not listed
    pub missing: usize,
    /// Listed but not expected
    pub extra: usize,
    /// Listed with another size
    pub size_mismatches: usize,
    /// `HeadObject`s made
    pub heads: usize,
    /// Split parts among them (every one is checked)
    pub split_parts_checked: usize,
    /// The digests checked
    pub digests: Digests,
    /// HEADs whose metadata matched: `whole-parts`, plus `blake3` and on parts `whole-blake3`
    /// unless the digests are `none`; none at all in a whole layout
    pub metadata_ok: usize,
    /// HEADs whose stored CRC-64/NVME matched the bytes written
    pub crc_ok: usize,
    /// HEADs with no stored CRC-64/NVME to compare (allowed only in a whole layout, where a
    /// tool may store another checksum or none)
    pub crc_absent: usize,
    /// HEADs by the `x-amz-checksum-type` S3 reported (`none` when it reported none)
    pub checksum_types: BTreeMap<String, usize>,
    /// Objects whose reported BLAKE3 matched the manifest (`--digests report`)
    pub reported_blake3_ok: usize,
    /// Split files whose reported whole BLAKE3 matched the manifest (`--digests report`)
    pub reported_whole_blake3_ok: usize,
    /// The first problems found
    pub problems: Vec<String>,
    /// Whether everything checked out
    pub ok: bool,
}

/// What one object must look like
#[derive(Debug)]
struct Expect<'a> {
    key: &'a str,
    size: u64,
    crc64nvme: &'a str,
    blake3: Option<&'a str>,
    whole_blake3: Option<&'a str>,
    whole_parts: Option<u64>,
    // without BLAKE3 a staged object's CRC is its only content check, so it must be there
    crc_required: bool,
}

impl<'a> Expect<'a> {
    /// A staged object, carrying what `digests` attach
    fn staged(object: &'a ExpectedObject, digests: Digests) -> Self {
        let blake3 = digests == Digests::Blake3;
        Self {
            key: &object.key,
            size: object.size,
            crc64nvme: &object.crc64nvme,
            blake3: blake3.then_some(object.blake3.as_str()),
            whole_blake3: object.whole_blake3.as_deref().filter(|_| blake3),
            whole_parts: object.whole_parts,
            crc_required: !blake3,
        }
    }

    /// A whole file, uploaded as one object with no metadata
    fn whole(file: &'a ExpectedFile) -> Self {
        Self {
            key: &file.path,
            size: file.size,
            crc64nvme: &file.crc64nvme,
            blake3: None,
            whole_blake3: None,
            whole_parts: None,
            crc_required: false,
        }
    }
}

/// The field of an `upload` result `verify` reads
#[derive(Deserialize)]
struct UploadDigests {
    reported_blake3: Option<ReportedBlake3>,
}

/// Compares a report-digest upload's BLAKE3 hashes with the manifest's `objects`: exactly their
/// keys, each object's own hash, and each split file's whole hash. Returns the objects and
/// split files that matched, and the problems
fn check_reported(
    objects: &[&ExpectedObject],
    reported: &ReportedBlake3,
) -> (usize, usize, Vec<String>) {
    let mut problems = Vec::new();
    let mut objects_ok = 0;
    let mut wholes: BTreeMap<&str, &str> = BTreeMap::new();
    for object in objects {
        match reported.objects.get(&object.key) {
            Some(hash) if *hash == object.blake3 => objects_ok += 1,
            Some(hash) => problems.push(format!(
                "{}: reported BLAKE3 {hash} != {}",
                object.key, object.blake3
            )),
            None => problems.push(format!("{}: no reported BLAKE3", object.key)),
        }
        if let Some(whole) = &object.whole_blake3 {
            wholes.insert(&object.file, whole);
        }
    }
    let keys: BTreeMap<&str, ()> = objects.iter().map(|o| (o.key.as_str(), ())).collect();
    for key in reported.objects.keys() {
        if !keys.contains_key(key.as_str()) {
            problems.push(format!("{key}: reported but not expected"));
        }
    }
    let mut wholes_ok = 0;
    for (file, whole) in &wholes {
        match reported.whole_files.get(*file) {
            Some(hash) if hash == whole => wholes_ok += 1,
            Some(hash) => problems.push(format!("{file}: reported whole BLAKE3 {hash} != {whole}")),
            None => problems.push(format!("{file}: no reported whole BLAKE3")),
        }
    }
    for file in reported.whole_files.keys() {
        if !wholes.contains_key(file.as_str()) {
            problems.push(format!(
                "{file}: whole BLAKE3 reported for a file that is not split"
            ));
        }
    }
    (objects_ok, wholes_ok, problems)
}

/// What one HEAD showed: metadata problems, and the CRC comparison when S3 stored a CRC
struct HeadCheck {
    metadata: Vec<String>,
    crc: Option<Result<(), String>>,
    checksum_type: String,
}

/// What `verify` compares of a HEAD
struct Seen<'a> {
    size: u64,
    crc64nvme: Option<Crc64Nvme>,
    checksum_type: Option<ChecksumType>,
    metadata: &'a BTreeMap<String, String>,
}

impl<'a> From<&'a RemoteObjectInfo> for Seen<'a> {
    fn from(info: &'a RemoteObjectInfo) -> Self {
        Self {
            size: info.size,
            crc64nvme: info.crc64nvme,
            checksum_type: info.checksum_type,
            metadata: &info.metadata,
        }
    }
}

/// Compares what a HEAD showed with what the object must be
fn check_head(expected: &Expect<'_>, info: Seen<'_>) -> HeadCheck {
    let mut metadata = Vec::new();
    let key = expected.key;
    if info.size != expected.size {
        metadata.push(format!(
            "{key}: HEAD size {} != {}",
            info.size, expected.size
        ));
    }
    let meta = |name: &str| info.metadata.get(name).map(String::as_str);
    if meta("blake3") != expected.blake3 {
        metadata.push(format!(
            "{key}: blake3 {:?} != {:?}",
            meta("blake3"),
            expected.blake3
        ));
    }
    if meta("whole-blake3") != expected.whole_blake3 {
        metadata.push(format!(
            "{key}: whole-blake3 {:?} != {:?}",
            meta("whole-blake3"),
            expected.whole_blake3
        ));
    }
    let parts = expected.whole_parts.map(|parts| parts.to_string());
    if meta("whole-parts") != parts.as_deref() {
        metadata.push(format!(
            "{key}: whole-parts {:?} != {parts:?}",
            meta("whole-parts")
        ));
    }
    if expected.crc_required && info.crc64nvme.is_none() {
        metadata.push(format!("{key}: no CRC-64/NVME stored"));
    }
    let crc = info.crc64nvme.map(|crc| {
        if Some(crc) == Crc64Nvme::from_base64(expected.crc64nvme).ok() {
            Ok(())
        } else {
            Err(format!(
                "{key}: CRC-64/NVME {} != {}",
                crc.to_base64(),
                expected.crc64nvme
            ))
        }
    });
    let checksum_type = match info.checksum_type {
        Some(ChecksumType::FullObject) => "full-object",
        Some(ChecksumType::Composite) => "composite",
        None => "none",
    };
    HeadCheck {
        metadata,
        crc,
        checksum_type: checksum_type.to_string(),
    }
}

/// Lists the prefix once and compares it with the manifest's objects for the run's files and
/// layout, then HEADs every split part, every object over 64 MiB and a sample of the rest
pub async fn verify(args: &VerifyArgs) -> Result<VerifyReport> {
    if args.layout == Layout::Whole && args.digests != Digests::None {
        bail!("a whole layout carries no BLAKE3; verify it with --digests none");
    }
    if (args.digests == Digests::Report) != args.upload.is_some() {
        bail!("--upload goes with --digests report, and only with it");
    }
    let manifest = Manifest::load(&args.manifest)?;
    let expected: Vec<Expect<'_>> = match args.layout {
        Layout::Staged => manifest
            .objects_in(args.files)?
            .into_iter()
            .map(|object| Expect::staged(object, args.digests))
            .collect(),
        Layout::Whole => manifest
            .files_in(args.files)
            .into_values()
            .map(Expect::whole)
            .collect(),
    };
    let ctx = args.s3.context(args.concurrency)?;
    let prefix = args.s3.prefix.clone();
    let listed: BTreeMap<String, u64> = ctx
        .list()
        .await?
        .into_iter()
        .map(|(key, size)| {
            let rel = key
                .strip_prefix(&prefix)
                .ok_or_else(|| eyre!("listed {key} outside {prefix}"))?
                .to_string();
            Ok((rel, size))
        })
        .collect::<Result<_>>()?;
    let by_key: BTreeMap<&str, &Expect<'_>> =
        expected.iter().map(|object| (object.key, object)).collect();
    let mut report = VerifyReport {
        prefix: prefix.clone(),
        files: args.files,
        layout: args.layout,
        digests: args.digests,
        expected: by_key.len(),
        listed: listed.len(),
        expected_bytes: expected.iter().map(|object| object.size).sum(),
        listed_bytes: listed.values().sum(),
        ..VerifyReport::default()
    };
    let mut problems = Vec::new();
    if let Some(upload) = &args.upload {
        let text =
            std::fs::read(upload).wrap_err_with(|| format!("reading {}", upload.display()))?;
        let digests: UploadDigests = serde_json::from_slice(&text)
            .wrap_err_with(|| format!("parsing {}", upload.display()))?;
        let Some(reported) = digests.reported_blake3 else {
            bail!("{} holds no reported BLAKE3", upload.display());
        };
        let (objects_ok, wholes_ok, found) =
            check_reported(&manifest.objects_in(args.files)?, &reported);
        report.reported_blake3_ok = objects_ok;
        report.reported_whole_blake3_ok = wholes_ok;
        problems.extend(found);
    }
    for (key, object) in &by_key {
        match listed.get(*key) {
            None => {
                report.missing += 1;
                problems.push(format!("{key}: missing"));
            }
            Some(&size) if size != object.size => {
                report.size_mismatches += 1;
                problems.push(format!("{key}: listed size {size} != {}", object.size));
            }
            Some(_) => {}
        }
    }
    for key in listed.keys() {
        if !by_key.contains_key(key.as_str()) {
            report.extra += 1;
            problems.push(format!("{key}: not expected"));
        }
    }

    let every = args.sample_every.max(1);
    let sample: Vec<&Expect<'_>> = expected
        .iter()
        .enumerate()
        .filter(|(index, object)| {
            !args.list_only
                && (object.whole_parts.is_some() || object.size > 64 << 20 || index % every == 0)
        })
        .map(|(_, object)| object)
        .collect();
    report.heads = sample.len();
    report.split_parts_checked = sample.iter().filter(|o| o.whole_parts.is_some()).count();
    let ctx = &ctx;
    let prefix = &prefix;
    let results: Vec<HeadCheck> = futures::stream::iter(sample)
        .map(|object| async move {
            let key = format!("{prefix}{}", object.key);
            let info = ctx
                .head(&key)
                .await
                .wrap_err_with(|| format!("HEAD {key}"))?;
            Ok::<_, eyre::Report>(match info {
                Some(info) => check_head(object, Seen::from(&info)),
                None => HeadCheck {
                    metadata: vec![format!("{}: HEAD found nothing", object.key)],
                    crc: None,
                    checksum_type: "missing".to_string(),
                },
            })
        })
        .buffer_unordered(args.concurrency.max(1))
        .try_collect()
        .await?;
    for check in results {
        if check.metadata.is_empty() {
            report.metadata_ok += 1;
        }
        problems.extend(check.metadata);
        match check.crc {
            Some(Ok(())) => report.crc_ok += 1,
            Some(Err(problem)) => problems.push(problem),
            None => report.crc_absent += 1,
        }
        *report
            .checksum_types
            .entry(check.checksum_type)
            .or_default() += 1;
    }
    report.ok = problems.is_empty();
    problems.truncate(30);
    report.problems = problems;
    Ok(report)
}

/// `delete` arguments
#[derive(Args, Debug)]
pub struct DeleteArgs {
    #[command(flatten)]
    pub s3: S3Args,
    /// Requests at once
    #[arg(long, default_value_t = 128)]
    pub concurrency: usize,
}

/// What `delete` did
#[derive(Debug, Serialize)]
pub struct DeleteReport {
    /// The prefix emptied
    pub prefix: String,
    /// Objects deleted
    pub deleted: usize,
    /// Objects a final listing still shows (0 on success)
    pub remaining: usize,
}

/// Deletes every object under the prefix, listing again until nothing is left (at most three
/// rounds)
pub async fn delete(args: &DeleteArgs) -> Result<DeleteReport> {
    let ctx = args.s3.context(args.concurrency)?;
    let mut deleted = 0;
    for _ in 0..3 {
        let keys = ctx.list().await?;
        if keys.is_empty() {
            break;
        }
        let ctx = &ctx;
        let count = keys.len();
        futures::stream::iter(keys)
            .map(|(key, _)| async move { ctx.delete(&key).await })
            .buffer_unordered(args.concurrency.max(1))
            .try_collect::<Vec<()>>()
            .await?;
        deleted += count;
        eprintln!("delete: {count} objects under {}", args.s3.prefix);
    }
    let remaining = ctx.list().await?.len();
    Ok(DeleteReport {
        prefix: args.s3.prefix.clone(),
        deleted,
        remaining,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part() -> ExpectedObject {
        ExpectedObject {
            key: "big.part-0001".to_string(),
            file: "big".to_string(),
            size: 4,
            blake3: "b3".to_string(),
            crc64nvme: Crc64Nvme::of(b"abcd").to_base64(),
            whole_blake3: Some("whole".to_string()),
            whole_parts: Some(3),
        }
    }

    fn file() -> ExpectedFile {
        ExpectedFile {
            path: "big".to_string(),
            size: 4,
            crc64nvme: Crc64Nvme::of(b"abcd").to_base64(),
            large: true,
        }
    }

    fn problems(expect: &Expect<'_>, crc: Option<Crc64Nvme>, metadata: &[(&str, &str)]) -> usize {
        let metadata: BTreeMap<String, String> = metadata
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        let seen = Seen {
            size: 4,
            crc64nvme: crc,
            checksum_type: crc.map(|_| ChecksumType::FullObject),
            metadata: &metadata,
        };
        let check = check_head(expect, seen);
        check.metadata.len() + usize::from(matches!(check.crc, Some(Err(_))))
    }

    #[test]
    fn digests_decide_what_a_head_must_carry() {
        let part = part();
        let (b3, none) = (
            Expect::staged(&part, Digests::Blake3),
            Expect::staged(&part, Digests::None),
        );
        let crc = Some(Crc64Nvme::of(b"abcd"));
        let staged = [
            ("blake3", "b3"),
            ("whole-blake3", "whole"),
            ("whole-parts", "3"),
        ];
        assert_eq!(problems(&b3, crc, &staged), 0);
        // a BLAKE3 run needs its metadata digests, a CRC alone is not enough
        assert_eq!(problems(&b3, crc, &[("whole-parts", "3")]), 2);
        // a no-BLAKE3 run must carry no BLAKE3, and its CRC must be there and right
        assert_eq!(problems(&none, crc, &[("whole-parts", "3")]), 0);
        assert_eq!(problems(&none, None, &[("whole-parts", "3")]), 1);
        let wrong = Some(Crc64Nvme::of(b"abce"));
        assert_eq!(problems(&none, wrong, &[("whole-parts", "3")]), 1);
        assert_eq!(problems(&none, crc, &staged), 2);
        // a report run stores no BLAKE3 either, and needs its CRC like a no-BLAKE3 run
        let report = Expect::staged(&part, Digests::Report);
        assert_eq!(problems(&report, crc, &[("whole-parts", "3")]), 0);
        assert_eq!(problems(&report, None, &[("whole-parts", "3")]), 1);
    }

    #[test]
    fn reported_blake3_must_match_every_object_and_split_file() {
        let (part, whole_file) = (
            part(),
            ExpectedObject {
                key: "small".to_string(),
                file: "small".to_string(),
                whole_blake3: None,
                whole_parts: None,
                blake3: "s3".to_string(),
                ..part()
            },
        );
        let objects = [&part, &whole_file];
        let good = ReportedBlake3 {
            objects: [("big.part-0001", "b3"), ("small", "s3")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .into(),
            whole_files: [("big".to_string(), "whole".to_string())].into(),
        };
        assert_eq!(check_reported(&objects, &good), (2, 1, Vec::new()));

        // a wrong object hash, a missing whole hash and an unexpected key are each a problem
        let mut bad = ReportedBlake3 {
            objects: good.objects.clone(),
            whole_files: BTreeMap::new(),
        };
        bad.objects.insert("small".to_string(), "other".to_string());
        bad.objects.insert("stray".to_string(), "x".to_string());
        let (objects_ok, wholes_ok, problems) = check_reported(&objects, &bad);
        assert_eq!((objects_ok, wholes_ok, problems.len()), (1, 0, 3));
    }

    #[test]
    fn a_whole_file_object_carries_no_metadata_and_may_lack_a_crc() {
        let file = file();
        let whole = Expect::whole(&file);
        assert_eq!(problems(&whole, Some(Crc64Nvme::of(b"abcd")), &[]), 0);
        // another tool's checksum, or none: the listed size is the check
        assert_eq!(problems(&whole, None, &[]), 0);
        // but a CRC that is there must be right, and staged metadata is not expected
        assert_eq!(problems(&whole, Some(Crc64Nvme::of(b"abce")), &[]), 1);
        assert_eq!(
            problems(
                &whole,
                Some(Crc64Nvme::of(b"abcd")),
                &[("whole-parts", "3")]
            ),
            1
        );
    }
}
