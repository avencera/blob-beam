//! The bucket side: one S3 context from the run's environment, listing, `HeadObject`,
//! `DeleteObject`, and the post-upload verification against the manifest

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use blob_beam::checksum::Crc64Nvme;
use blob_beam::engine::silent;
use blob_beam::retry::is_retryable_status;
use blob_beam::sigv4::{CredentialOrigin, S3Signer, load_credentials};
use blob_beam::source::{Addressing, BucketName, S3Auth, S3Endpoint, S3Key, S3Prefix};
use blob_beam::sync::{S3PrefixUrl, SyncFilter, list_objects};
use blob_beam::transport::{WriteBody, WriteMethod, WriteRequest};
use blob_beam::upload::{RemoteObjectInfo, S3ObjectTarget, StateDir, UploadConfig, Uploader};
use blob_beam::{FetchConfig, Fetcher, SourceResolver, Transport, TransportConfig};
use clap::Args;
use eyre::{Result, WrapErr, bail, eyre};
use futures::{StreamExt, TryStreamExt};
use serde::Serialize;

use crate::tree::{ExpectedObject, Manifest};
use crate::upload::Digests;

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

/// `verify` arguments
#[derive(Args, Debug)]
pub struct VerifyArgs {
    /// The manifest `gen` wrote
    #[arg(long)]
    pub manifest: PathBuf,
    #[command(flatten)]
    pub s3: S3Args,
    /// HEAD every split part and multipart object, and every Nth other object
    #[arg(long, default_value_t = 40)]
    pub sample_every: usize,
    /// Requests at once
    #[arg(long, default_value_t = 64)]
    pub concurrency: usize,
    /// The digests the upload attached; with `none`, every sampled HEAD must carry the
    /// manifest's CRC-64/NVME instead of `blake3` and `whole-blake3`
    #[arg(long, value_enum, default_value_t = Digests::Blake3)]
    pub digests: Digests,
    /// Where the JSON result goes (stdout too)
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// What `verify` found
#[derive(Debug, Default, Serialize)]
pub struct VerifyReport {
    /// The prefix checked
    pub prefix: String,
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
    /// unless the digests are `none`
    pub metadata_ok: usize,
    /// HEADs whose stored CRC-64/NVME matched the bytes written
    pub crc_ok: usize,
    /// HEADs with no stored CRC-64/NVME to compare
    pub crc_absent: usize,
    /// The first problems found
    pub problems: Vec<String>,
    /// Whether everything checked out
    pub ok: bool,
}

/// What one HEAD showed: metadata problems, and the CRC comparison when S3 stored a CRC
struct HeadCheck {
    metadata: Vec<String>,
    crc: Option<Result<(), String>>,
}

/// What `verify` compares of a HEAD
struct Seen<'a> {
    size: u64,
    crc64nvme: Option<Crc64Nvme>,
    metadata: &'a BTreeMap<String, String>,
}

impl<'a> From<&'a RemoteObjectInfo> for Seen<'a> {
    fn from(info: &'a RemoteObjectInfo) -> Self {
        Self {
            size: info.size,
            crc64nvme: info.crc64nvme,
            metadata: &info.metadata,
        }
    }
}

/// Compares what a HEAD showed with `expected`
fn check_head(expected: &ExpectedObject, info: Seen<'_>, digests: Digests) -> HeadCheck {
    let mut metadata = Vec::new();
    let key = &expected.key;
    if info.size != expected.size {
        metadata.push(format!(
            "{key}: HEAD size {} != {}",
            info.size, expected.size
        ));
    }
    let meta = |name: &str| info.metadata.get(name).map(String::as_str);
    let (blake3, whole_blake3) = match digests {
        Digests::Blake3 => (
            Some(expected.blake3.as_str()),
            expected.whole_blake3.as_deref(),
        ),
        Digests::None => (None, None),
    };
    if meta("blake3") != blake3 {
        metadata.push(format!("{key}: blake3 {:?} != {blake3:?}", meta("blake3")));
    }
    if meta("whole-blake3") != whole_blake3 {
        metadata.push(format!(
            "{key}: whole-blake3 {:?} != {whole_blake3:?}",
            meta("whole-blake3")
        ));
    }
    let parts = expected.whole_parts.map(|parts| parts.to_string());
    if meta("whole-parts") != parts.as_deref() {
        metadata.push(format!(
            "{key}: whole-parts {:?} != {parts:?}",
            meta("whole-parts")
        ));
    }
    // without BLAKE3 the CRC is the only content check, so it must be there
    if digests == Digests::None && info.crc64nvme.is_none() {
        metadata.push(format!("{key}: no CRC-64/NVME stored"));
    }
    let crc = info.crc64nvme.map(|crc| {
        if Some(crc) == Crc64Nvme::from_base64(&expected.crc64nvme).ok() {
            Ok(())
        } else {
            Err(format!(
                "{key}: CRC-64/NVME {} != {}",
                crc.to_base64(),
                expected.crc64nvme
            ))
        }
    });
    HeadCheck { metadata, crc }
}

/// Lists the prefix and compares it with the manifest, then HEADs every split part, every
/// object over 64 MiB and a sample of the rest
pub async fn verify(args: &VerifyArgs) -> Result<VerifyReport> {
    let manifest = Manifest::load(&args.manifest)?;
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
    let expected: BTreeMap<&str, &ExpectedObject> = manifest
        .objects
        .iter()
        .map(|object| (object.key.as_str(), object))
        .collect();
    let mut report = VerifyReport {
        prefix: prefix.clone(),
        digests: args.digests,
        expected: expected.len(),
        listed: listed.len(),
        expected_bytes: manifest.total_bytes,
        listed_bytes: listed.values().sum(),
        ..VerifyReport::default()
    };
    let mut problems = Vec::new();
    for (key, object) in &expected {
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
    let listed_keys: BTreeSet<&str> = listed.keys().map(String::as_str).collect();
    for key in listed_keys.difference(&expected.keys().copied().collect()) {
        report.extra += 1;
        problems.push(format!("{key}: not in the manifest"));
    }

    let every = args.sample_every.max(1);
    let sample: Vec<&ExpectedObject> = manifest
        .objects
        .iter()
        .enumerate()
        .filter(|(index, object)| {
            object.whole_parts.is_some() || object.size > 64 << 20 || index % every == 0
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
                Some(info) => check_head(object, Seen::from(&info), args.digests),
                None => HeadCheck {
                    metadata: vec![format!("{}: HEAD found nothing", object.key)],
                    crc: None,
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
            size: 4,
            blake3: "b3".to_string(),
            crc64nvme: Crc64Nvme::of(b"abcd").to_base64(),
            whole_blake3: Some("whole".to_string()),
            whole_parts: Some(3),
        }
    }

    fn problems(crc: Option<Crc64Nvme>, metadata: &[(&str, &str)], digests: Digests) -> usize {
        let metadata: BTreeMap<String, String> = metadata
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        let seen = Seen {
            size: 4,
            crc64nvme: crc,
            metadata: &metadata,
        };
        let check = check_head(&part(), seen, digests);
        check.metadata.len() + usize::from(matches!(check.crc, Some(Err(_))))
    }

    #[test]
    fn digests_decide_what_a_head_must_carry() {
        let crc = Some(Crc64Nvme::of(b"abcd"));
        let staged = [
            ("blake3", "b3"),
            ("whole-blake3", "whole"),
            ("whole-parts", "3"),
        ];
        assert_eq!(problems(crc, &staged, Digests::Blake3), 0);
        // a BLAKE3 run needs its metadata digests, a CRC alone is not enough
        assert_eq!(problems(crc, &[("whole-parts", "3")], Digests::Blake3), 2);
        // a no-BLAKE3 run must carry no BLAKE3, and its CRC must be there and right
        assert_eq!(problems(crc, &[("whole-parts", "3")], Digests::None), 0);
        assert_eq!(problems(None, &[("whole-parts", "3")], Digests::None), 1);
        assert_eq!(
            problems(
                Some(Crc64Nvme::of(b"abce")),
                &[("whole-parts", "3")],
                Digests::None
            ),
            1
        );
        assert_eq!(problems(crc, &staged, Digests::None), 2);
    }
}
