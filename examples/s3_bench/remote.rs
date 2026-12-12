//! The bucket side: one authenticated context from the run's environment, listing, `HeadObject`,
//! `DeleteObject`, and the post-upload verification against the manifest

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use blob_beam::checksum::{Crc32c, Crc64Nvme};
use blob_beam::engine::silent;
use blob_beam::gcs::{GcsTransportMode, Generation};
use blob_beam::gcs_auth::{BearerAuth, GcsAuth};
use blob_beam::s3proto::ChecksumType;
use blob_beam::sigv4::{CredentialOrigin, S3Signer, load_credentials};
use blob_beam::source::{Addressing, S3Auth, S3Endpoint, S3Prefix};
use blob_beam::sync::{ListedObject, PrefixUrl, S3PrefixUrl, SyncFilter, list_objects};
use blob_beam::upload::{
    BucketTarget, DeleteTarget, GcsWritePolicy, ListedEntry, Overwrite, RemoteObjectInfo, StateDir,
    UploadConfig, UploadTarget, Uploader, WritePrecondition,
};
use blob_beam::{FetchConfig, Fetcher, SourceResolver, Transport, TransportConfig};
use clap::{Args, ValueEnum};
use eyre::{Result, WrapErr, bail, ensure, eyre};
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};

use crate::tree::{ExpectedFile, ExpectedObject, FileSet, Manifest};
use crate::upload::{Digests, ReportedBlake3};

/// Remote selection, parsed before any disk or network access
#[derive(Args, Clone, Debug)]
pub struct RemoteArgs {
    /// Select Cloud Storage and its requested route (omit for S3)
    #[arg(long)]
    pub gcs_transport: Option<GcsTransportMode>,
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

/// Provider-bound prefix, identity and shared client
pub struct Remote {
    pub resolver: SourceResolver,
    pub prefix: PrefixUrl,
    pub transport: Transport,
}

impl RemoteArgs {
    fn s3_resolver(&self) -> Result<SourceResolver> {
        let endpoint = S3Endpoint::new(self.endpoint.as_deref(), &self.region, Addressing::Auto)?;
        let Some((credentials, CredentialOrigin::Environment)) =
            load_credentials(&|name| std::env::var(name).ok(), None)?
        else {
            bail!("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set in the environment");
        };
        Ok(SourceResolver {
            s3_endpoint: endpoint,
            s3_auth: S3Auth::SigV4(Arc::new(S3Signer::new(credentials, self.region.clone()))),
            ..SourceResolver::default()
        })
    }

    /// Bind credentials once so the whole plan shares one provider and route cache
    pub async fn connect(&self, connections: usize) -> Result<Remote> {
        ensure!(
            self.prefix.ends_with('/') && self.prefix.len() >= 2,
            "--prefix must be a non-empty prefix ending in '/'"
        );
        let transport = Transport::new(TransportConfig {
            connections: connections.try_into()?,
            gcs_transport: self.gcs_transport.unwrap_or_default(),
            ..TransportConfig::default()
        })?;
        let (prefix, resolver) = if let Some(mode) = self.gcs_transport {
            ensure!(
                self.endpoint.is_none() && !self.bucket.contains('/'),
                "GCS requires a bucket name and no S3 endpoint"
            );
            ensure!(
                mode != GcsTransportMode::GrpcBidi,
                "use parallel ReadObject for this benchmark"
            );
            let url = format!("gs://{}/{}", self.bucket, self.prefix).parse()?;
            let GcsAuth::Bearer(auth) = GcsAuth::discover(&|k| std::env::var(k).ok())?.auth else {
                bail!("GCS benchmarks require credentials")
            };
            let provider = auth
                .provider()
                .await?
                .ok_or_else(|| eyre!("GCS benchmarks require credentials"))?;
            (
                PrefixUrl::Gcs(url),
                SourceResolver {
                    gcs_auth: GcsAuth::Bearer(BearerAuth::Provider(provider)),
                    ..SourceResolver::default()
                },
            )
        } else {
            (
                PrefixUrl::S3(S3PrefixUrl {
                    bucket: self.bucket.parse()?,
                    prefix: S3Prefix::directory(&self.prefix)?,
                }),
                self.s3_resolver()?,
            )
        };
        Ok(Remote {
            prefix,
            resolver,
            transport,
        })
    }
}

impl Remote {
    /// Use the current provider's unconditional write operation
    pub fn target(&self, key: &str) -> Result<UploadTarget> {
        Ok(match self.prefix.bucket(&self.resolver) {
            BucketTarget::S3(bucket) => {
                UploadTarget::s3(bucket.object(key.parse()?), Overwrite::Always)
            }
            BucketTarget::Gcs(bucket) => UploadTarget::gcs(
                bucket.object(key.parse()?),
                GcsWritePolicy::Write(WritePrecondition::Unconditional),
            ),
        })
    }

    /// List without discarding generation or checksum evidence
    pub async fn list(&self, fetcher: &Fetcher) -> Result<Vec<ListedObject>> {
        list_objects(
            fetcher,
            &self.resolver,
            &self.prefix,
            &SyncFilter::default(),
        )
        .await
    }

    fn reader(&self) -> Fetcher {
        Fetcher::with_transport(self.transport.clone(), FetchConfig::default(), silent())
    }

    fn uploader(&self) -> Result<Uploader> {
        let state = std::env::temp_dir().join("s3-bench-head-state");
        Ok(Uploader::with_transport(
            self.transport.clone(),
            UploadConfig::new(StateDir::new(state)?),
            blob_beam::upload::silent(),
        ))
    }

    async fn head(&self, uploader: &Uploader, key: &str) -> Result<Option<RemoteObjectInfo>> {
        let UploadTarget::S3(target, _) = self.target(key)? else {
            bail!("expected S3 target")
        };
        uploader
            .head(&blob_beam::upload::ObjectTarget::S3(target))
            .await?
            .try_map(|info| match info {
                blob_beam::upload::ObjectInfo::S3(s) => Ok(s),
                _ => bail!("unexpected GCS metadata"),
            })?
            .into_option()
    }

    async fn delete(&self, uploader: &Uploader, entry: ListedObject) -> Result<()> {
        match (self.prefix.bucket(&self.resolver), entry) {
            (BucketTarget::S3(bucket), ListedObject::Listed(ListedEntry::S3(o))) => {
                uploader.delete_object(&bucket.object(o.key.parse()?)).await
            }
            (BucketTarget::Gcs(bucket), ListedObject::Listed(ListedEntry::Gcs(o))) => {
                uploader
                    .delete_object(DeleteTarget::Gcs(
                        &bucket.object(o.identity().object.clone()),
                        o.generation(),
                    ))
                    .await
            }
            _ => bail!("listing and target disagree"),
        }
    }
}

/// Ordered generation receipt for matching a transfer with its independent listing
pub type Versions = BTreeMap<String, (Generation, u64, Crc32c)>;

/// Bind the receipt to the exact bucket, prefix and staged layout
pub fn fingerprint(bucket: &str, prefix: &str, versions: &Versions) -> Result<String> {
    ensure!(!versions.is_empty(), "empty generation set");
    Ok(
        blake3::hash(&serde_json::to_vec(&(bucket, prefix, versions))?)
            .to_hex()
            .to_string(),
    )
}

/// Check every listed name, size and checksum before pinning a download
pub fn generations(
    list: &[ListedObject],
    prefix: &str,
    expected: &[&ExpectedObject],
) -> Result<Versions> {
    ensure!(
        !expected.is_empty() && list.len() == expected.len(),
        "incomplete GCS listing"
    );
    let mut versions = Versions::new();
    for entry in list {
        let ListedObject::Listed(ListedEntry::Gcs(o)) = entry else {
            bail!("missing GCS listing evidence")
        };
        let key = entry
            .key()
            .strip_prefix(prefix)
            .ok_or_else(|| eyre!("unexpected prefix"))?;
        ensure!(
            versions
                .insert(
                    key.to_owned(),
                    (o.generation(), o.stored_size(), o.crc32c())
                )
                .is_none(),
            "duplicate GCS key"
        );
    }
    for object in expected {
        let (_, size, crc) = versions
            .get(&object.key)
            .ok_or_else(|| eyre!("missing {}", object.key))?;
        ensure!(
            *size == object.size && Some(*crc) == object.crc32c,
            "{} failed size or CRC32C verification",
            object.key
        );
    }
    Ok(versions)
}

/// How a run lays its objects out under its prefix
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Layout {
    /// The staged layout, as `upload` writes it: a file over the split threshold as
    /// `<name>.part-NNNN` objects, every object with its metadata (`x-amz-meta-blake3` per
    /// object, `whole-blake3` and `whole-parts` on split parts)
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
    pub remote: RemoteArgs,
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
    /// Digest of the input manifest
    pub manifest_hash: String,
    /// Bucket containing the verified objects
    pub bucket: String,
    /// Hash of all checked GCS versions
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generations: Option<String>,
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
    let ctx = args.remote.connect(args.concurrency).await?;
    let prefix = args.remote.prefix.clone();
    let entries = ctx.list(&ctx.reader()).await?;
    let gcs = matches!(ctx.prefix, PrefixUrl::Gcs(_));
    let versions = if gcs {
        ensure!(
            !args.list_only && args.layout == Layout::Staged,
            "GCS requires full staged verification"
        );
        let versions = generations(&entries, &prefix, &manifest.objects_in(args.files)?)?;
        Some(fingerprint(&args.remote.bucket, &prefix, &versions)?)
    } else {
        None
    };
    let listed: BTreeMap<String, u64> = entries
        .iter()
        .map(|entry| {
            let key = entry.key();
            let size = entry.size().ok_or_else(|| eyre!("missing size"))?;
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
        manifest_hash: manifest.fingerprint()?,
        bucket: args.remote.bucket.clone(),
        generations: versions,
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

    if gcs {
        for entry in &entries {
            let ListedObject::Listed(ListedEntry::Gcs(snapshot)) = entry else {
                bail!("missing generation")
            };
            let object = by_key[&entry.key()[prefix.len()..]];
            let metadata = snapshot.metadata();
            if args.digests == Digests::Blake3 {
                ensure!(
                    metadata.get("blake3").map(String::as_str) == object.blake3
                        && metadata.get("whole-blake3").map(String::as_str) == object.whole_blake3
                        && metadata.get("whole-parts")
                            == object.whole_parts.map(|n| n.to_string()).as_ref(),
                    "{}: metadata mismatch",
                    object.key
                );
                report.metadata_ok += 1;
            }
        }
        report.crc_ok = entries.len();
        report.checksum_types.insert("crc32c".into(), entries.len());
        report.ok = problems.is_empty();
        report.problems = problems;
        return Ok(report);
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
    let uploader = &ctx.uploader()?;
    let results: Vec<HeadCheck> = futures::stream::iter(sample)
        .map(|object| async move {
            let key = format!("{prefix}{}", object.key);
            let info = ctx
                .head(uploader, &key)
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
    pub remote: RemoteArgs,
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
    let ctx = args.remote.connect(args.concurrency).await?;
    let uploader = &ctx.uploader()?;
    let reader = ctx.reader();
    let mut deleted = 0;
    for _ in 0..3 {
        let keys = ctx.list(&reader).await?;
        if keys.is_empty() {
            break;
        }
        let ctx = &ctx;
        let count = keys.len();
        futures::stream::iter(keys)
            .map(|entry| async move { ctx.delete(uploader, entry).await })
            .buffer_unordered(args.concurrency.max(1))
            .try_collect::<Vec<()>>()
            .await?;
        deleted += count;
        eprintln!("delete: {count} objects under {}", args.remote.prefix);
    }
    let remaining = ctx.list(&reader).await?.len();
    Ok(DeleteReport {
        prefix: args.remote.prefix.clone(),
        deleted,
        remaining,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn gcs_receipts_require_complete_unique_versions_with_matching_crc() {
        use serde_json::json;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let remote = Remote {
            prefix: PrefixUrl::Gcs("gs://test-data/p/".parse().unwrap()),
            resolver: SourceResolver::default(),
            transport: Transport::with_gcs_emulator(
                TransportConfig::default(),
                listener.local_addr().unwrap(),
            )
            .unwrap(),
        };
        let crc = Crc32c::of(b"abcd");
        let page = json!({"kind":"storage#objects","items":[{
            "bucket":"test-data","name":"p/big.part-0001","size":"4",
            "generation":"17","crc32c":crc
        }]})
        .to_string();
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            while !lines.next_line().await.unwrap().unwrap().is_empty() {}
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{page}",
                page.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        };
        let reader = remote.reader();
        let (list, ()) = tokio::join!(remote.list(&reader), serve);
        let list = list.unwrap();
        let mut object = part();
        object.crc32c = Some(crc);
        let mut versions = generations(&list, "p/", &[&object]).unwrap();
        assert_eq!(
            versions[&object.key],
            (Generation::try_from(17).unwrap(), 4, crc)
        );
        let digest = fingerprint("test-data", "p/", &versions).unwrap();
        assert_ne!(digest, fingerprint("test-data", "q/", &versions).unwrap());
        assert_ne!(digest, fingerprint("other", "p/", &versions).unwrap());
        versions.get_mut(&object.key).unwrap().0 = Generation::try_from(18).unwrap();
        assert_ne!(digest, fingerprint("test-data", "p/", &versions).unwrap());

        let mut other = part();
        other.key = "other".into();
        other.crc32c = Some(crc);
        let duplicate = [list[0].clone(), list[0].clone()];
        assert!(generations(&list, "p/", &[&object, &other]).is_err());
        assert!(generations(&duplicate, "p/", &[&object]).is_err());
        assert!(generations(&duplicate, "p/", &[&object, &other]).is_err());
        assert!(generations(&list, "p/", &[&other]).is_err());
        object.crc32c = Some(Crc32c::of(b"abce"));
        assert!(generations(&list, "p/", &[&object]).is_err());
    }

    fn part() -> ExpectedObject {
        ExpectedObject {
            key: "big.part-0001".to_string(),
            file: "big".to_string(),
            size: 4,
            blake3: "b3".to_string(),
            crc64nvme: Crc64Nvme::of(b"abcd").to_base64(),
            crc32c: None,
            whole_blake3: Some("whole".to_string()),
            whole_parts: Some(3),
        }
    }

    fn file() -> ExpectedFile {
        ExpectedFile {
            path: "big".to_string(),
            size: 4,
            crc64nvme: Crc64Nvme::of(b"abcd").to_base64(),
            crc32c: None,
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
