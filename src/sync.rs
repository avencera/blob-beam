//! Download a prefix from S3 or Cloud Storage, or select keys from a file

use std::path::Path;
use std::sync::Arc;

use eyre::{Result, WrapErr, bail, eyre};

use crate::bulk::{BulkFile, BulkPlan};
use crate::engine::{FetchEvent, Fetcher, Verification};
use crate::gcs::{GcsBucketTarget, GcsPrefixUrl, GcsSelection};
use crate::source::{BucketName, GcsObject, ObjectSource, S3Object, S3Prefix, SourceResolver};
use crate::types::SafeRelPath;
use crate::upload::{BucketTarget, ListedEntry, Pages, S3BucketTarget};

/// An `s3://bucket/prefix` to sync
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3PrefixUrl {
    /// The bucket
    pub bucket: BucketName,
    /// The directory-style prefix (empty or ending in `/`)
    pub prefix: S3Prefix,
}

impl std::str::FromStr for S3PrefixUrl {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.starts_with("gs://") {
            return Err(crate::gcs::UnsupportedGcsWrite.into());
        }
        let rest = text
            .strip_prefix("s3://")
            .ok_or_else(|| eyre!("expected an s3://bucket/prefix"))?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        Ok(Self {
            bucket: bucket.parse()?,
            prefix: S3Prefix::directory(prefix)?,
        })
    }
}

/// A provider-specific directory URL
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrefixUrl {
    /// An S3-compatible bucket and prefix
    S3(S3PrefixUrl),
    /// A Cloud Storage bucket and prefix
    Gcs(GcsPrefixUrl),
}

impl std::str::FromStr for PrefixUrl {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> Result<Self> {
        if raw.starts_with("gs://") {
            Ok(Self::Gcs(raw.parse()?))
        } else if raw.starts_with("s3://") {
            Ok(Self::S3(raw.parse()?))
        } else {
            bail!("expected s3:// or gs:// prefix")
        }
    }
}

impl PrefixUrl {
    /// The directory prefix including its final slash
    pub fn prefix(&self) -> &str {
        match self {
            Self::S3(url) => url.prefix.as_str(),
            Self::Gcs(url) => url.prefix().as_str(),
        }
    }

    /// Binds the bucket to the credentials of its provider
    pub fn bucket(&self, resolver: &SourceResolver) -> BucketTarget {
        match self {
            Self::S3(url) => BucketTarget::S3(S3BucketTarget {
                bucket: url.bucket.clone(),
                endpoint: resolver.s3_endpoint.clone(),
                auth: resolver.s3_auth.clone(),
            }),
            Self::Gcs(url) => BucketTarget::Gcs(GcsBucketTarget::new(
                url.bucket().clone(),
                resolver.gcs_auth.clone(),
            )),
        }
    }
}

/// An unprobed key or an entry with the evidence supplied by its store
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListedObject {
    /// A full key from a keys file
    Key(String),
    /// One provider listing record
    Listed(ListedEntry),
}

impl ListedObject {
    /// The literal full object name
    pub fn key(&self) -> &str {
        match self {
            Self::Key(key) => key,
            Self::Listed(ListedEntry::S3(entry)) => &entry.key,
            Self::Listed(ListedEntry::Gcs(snapshot)) => snapshot.identity().object.as_str(),
        }
    }

    /// The size returned by the listing, absent for unprobed keys
    pub fn size(&self) -> Option<u64> {
        match self {
            Self::Key(_) => None,
            Self::Listed(ListedEntry::S3(entry)) => Some(entry.size),
            Self::Listed(ListedEntry::Gcs(snapshot)) => Some(snapshot.stored_size()),
        }
    }
}

/// Lists objects in key order until the filter keeps enough entries or the listing ends
pub async fn list_objects(
    fetcher: &Fetcher,
    resolver: &SourceResolver,
    target: &PrefixUrl,
    filter: &SyncFilter,
) -> Result<Vec<ListedObject>> {
    let mut pages = Pages::new(target.bucket(resolver), target.prefix());
    let mut objects = Vec::new();
    let limit = filter.max_files.unwrap_or(usize::MAX);
    let mut kept = 0;
    while kept < limit {
        let Some(page) = pages
            .next(
                fetcher.transport(),
                &fetcher.config().retry,
                None,
                |url, notice| {
                    fetcher.emit(FetchEvent::Retrying {
                        source: url.clone(),
                        attempt: notice.attempt,
                        delay: notice.delay,
                        reason: notice.reason,
                    })
                },
            )
            .await?
        else {
            break;
        };
        for entry in page {
            let object = ListedObject::Listed(entry);
            kept += usize::from(filter.keeps(object.key()));
            objects.push(object);
            if kept == limit {
                break;
            }
        }
    }
    Ok(objects)
}

/// Reads a keys file: one full object key per line; blank lines and `#` comments are skipped
pub fn read_keys_file(path: &Path) -> Result<Vec<ListedObject>> {
    let text =
        std::fs::read_to_string(path).wrap_err_with(|| format!("reading {}", path.display()))?;
    Ok(text
        .lines()
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
        .map(|key| ListedObject::Key(key.to_owned()))
        .collect())
}

/// Filters for which listed objects to fetch
#[derive(Clone, Debug, Default)]
pub struct SyncFilter {
    /// Keep only keys ending in this
    pub suffix: Option<String>,
    /// Keep at most this many (in key order)
    pub max_files: Option<usize>,
}

impl SyncFilter {
    /// Whether a key is fetched: not a "directory" marker (ending in `/`), and ending with
    /// `suffix` when one is set
    pub fn keeps(&self, key: &str) -> bool {
        !key.ends_with('/')
            && self
                .suffix
                .as_deref()
                .is_none_or(|suffix| key.ends_with(suffix))
    }
}

/// Turns listed keys into a bulk plan: keeps what [`SyncFilter::keeps`] keeps, at most
/// `max_files` in key order, and maps each key below the prefix to a [`SafeRelPath`], failing on
/// any key outside the prefix or unsafe as a local path
pub fn plan_sync(
    resolver: &SourceResolver,
    target: &PrefixUrl,
    mut objects: Vec<ListedObject>,
    filter: &SyncFilter,
) -> Result<BulkPlan> {
    objects.retain(|object| filter.keeps(object.key()));
    objects.sort_by(|a, b| a.key().cmp(b.key()));
    objects.dedup_by(|a, b| a.key() == b.key());
    if let Some(max) = filter.max_files {
        objects.truncate(max);
    }
    let files = objects
        .into_iter()
        .map(|object| {
            let key = object.key();
            let rel = key
                .strip_prefix(target.prefix())
                .ok_or_else(|| eyre!("key is not under requested prefix"))?;
            let rel_path: SafeRelPath = rel.parse().wrap_err("unsafe local path under prefix")?;
            let size = object.size();
            let remote = match (target, &object) {
                (
                    PrefixUrl::S3(url),
                    ListedObject::Key(_) | ListedObject::Listed(ListedEntry::S3(_)),
                ) => resolver.resolve(&ObjectSource::S3(S3Object {
                    bucket: url.bucket.clone(),
                    key: key.parse()?,
                }))?,
                (PrefixUrl::Gcs(url), ListedObject::Key(_)) => {
                    resolver.resolve(&ObjectSource::Gcs(GcsObject {
                        bucket: url.bucket().clone(),
                        object: key.parse()?,
                    }))?
                }
                (PrefixUrl::Gcs(url), ListedObject::Listed(ListedEntry::Gcs(snapshot)))
                    if &snapshot.identity().bucket == url.bucket() =>
                {
                    resolver.resolve_gcs(
                        snapshot.identity(),
                        GcsSelection::Listed(Arc::new(snapshot.clone())),
                    )?
                }
                _ => bail!("listing is for a different bucket or provider"),
            };
            Ok(BulkFile {
                object: remote,
                rel_path,
                verification: Verification::None,
                size,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(BulkPlan {
        files,
        joins: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_keys_under_prefix() {
        let target: PrefixUrl = "s3://bucket/data".parse().unwrap();
        assert_eq!(target.prefix(), "data/");
        let objects = vec![
            ListedObject::Key("data/b.bin".into()),
            ListedObject::Key("data/a.bin".into()),
            ListedObject::Key("data/sub/".into()),
            ListedObject::Key("data/c.txt".into()),
        ];
        let filter = SyncFilter {
            suffix: Some(".bin".into()),
            max_files: Some(1),
        };
        let plan = plan_sync(&SourceResolver::default(), &target, objects, &filter).unwrap();
        assert_eq!(plan.files.len(), 1);
        assert_eq!(plan.files[0].rel_path.as_str(), "a.bin");
        assert_eq!(plan.files[0].size, None);

        let outside = vec![ListedObject::Key("other/x".into())];
        assert!(
            plan_sync(
                &SourceResolver::default(),
                &target,
                outside,
                &SyncFilter::default()
            )
            .is_err()
        );
        let unsafe_key = vec![ListedObject::Key("data/a b".into())];
        assert!(
            plan_sync(
                &SourceResolver::default(),
                &target,
                unsafe_key,
                &SyncFilter::default()
            )
            .is_err()
        );
    }
}
