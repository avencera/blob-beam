//! `sync`: bulk download of an S3 / S3-compatible prefix, listed with `ListObjectsV2` or given
//! as a keys file

use std::path::Path;

use eyre::{Result, WrapErr, eyre};

use crate::bulk::{BulkFile, BulkPlan};
use crate::engine::{Fetcher, Verification};
use crate::s3proto::{BucketObject, ListObjectsCursor, NextListPage};
use crate::source::{BucketName, RemoteObject, S3Key, S3Object, S3Prefix, SourceResolver};
use crate::transport::ObjectReply;
use crate::types::SafeRelPath;

/// The largest listing page read into memory
const MAX_PAGE_BYTES: usize = 32 << 20;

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
        let rest = text
            .strip_prefix("s3://")
            .ok_or_else(|| eyre!("expected an s3://bucket/prefix, got {text:?}"))?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        Ok(Self {
            bucket: bucket.parse()?,
            prefix: S3Prefix::directory(prefix)?,
        })
    }
}

/// One object to sync, listed or read from a keys file
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    /// The key
    pub key: String,
    /// The size, if known (a listing gives it, a keys file does not)
    pub size: Option<u64>,
}

impl From<BucketObject> for ListedObject {
    fn from(object: BucketObject) -> Self {
        Self {
            key: object.key,
            size: Some(object.size),
        }
    }
}

/// Lists objects under `prefix` with `ListObjectsV2`, following continuation tokens until the
/// listing ends or, with `filter.max_files`, until that many keys the filter keeps are listed
/// (listings come in key order, the order [`plan_sync`] picks from)
pub async fn list_objects(
    fetcher: &Fetcher,
    resolver: &SourceResolver,
    target: &S3PrefixUrl,
    filter: &SyncFilter,
) -> Result<Vec<ListedObject>> {
    let mut objects = Vec::new();
    let mut kept = 0usize;
    let mut cursor = ListObjectsCursor::new(target.prefix.as_str());
    while *cursor.next() != NextListPage::Finished {
        let object = RemoteObject::new(
            resolver.s3_endpoint.list_url(
                &target.bucket,
                target.prefix.as_str(),
                cursor.next().token(),
                None,
            )?,
            resolver.s3_request_auth(),
        );
        let body = fetcher
            .fetch_bytes(&object, MAX_PAGE_BYTES)
            .await
            .and_then(ObjectReply::into_found)
            .wrap_err_with(|| {
                format!("listing s3://{}/{}", target.bucket, target.prefix.as_str())
            })?;
        let page = cursor.advance(&body)?;
        kept += page
            .iter()
            .filter(|object| filter.keeps(&object.key))
            .count();
        objects.extend(page.into_iter().map(ListedObject::from));
        if filter.max_files.is_some_and(|max| kept >= max) {
            break;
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
        .map(str::trim_end)
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
        .map(|key| ListedObject {
            key: key.to_string(),
            size: None,
        })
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
    target: &S3PrefixUrl,
    mut objects: Vec<ListedObject>,
    filter: &SyncFilter,
) -> Result<BulkPlan> {
    objects.retain(|object| filter.keeps(&object.key));
    objects.sort_by(|a, b| a.key.cmp(&b.key));
    objects.dedup_by(|a, b| a.key == b.key);
    if let Some(max) = filter.max_files {
        objects.truncate(max);
    }
    let files = objects
        .into_iter()
        .map(|object| {
            let rel = object
                .key
                .strip_prefix(target.prefix.as_str())
                .ok_or_else(|| {
                    eyre!(
                        "key {:?} is not under prefix {:?}",
                        object.key,
                        target.prefix.as_str()
                    )
                })?;
            let rel_path: SafeRelPath = rel
                .parse()
                .wrap_err_with(|| format!("key {:?} is not a safe local path", object.key))?;
            let key: S3Key = object.key.parse()?;
            Ok(BulkFile {
                object: resolver.resolve(&crate::source::ObjectSource::S3(S3Object {
                    bucket: target.bucket.clone(),
                    key,
                }))?,
                rel_path,
                verification: Verification::None,
                size: object.size,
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
        let target: S3PrefixUrl = "s3://bucket/data".parse().unwrap();
        assert_eq!(target.prefix.as_str(), "data/");
        let objects = vec![
            ListedObject {
                key: "data/b.bin".into(),
                size: Some(2),
            },
            ListedObject {
                key: "data/a.bin".into(),
                size: Some(1),
            },
            ListedObject {
                key: "data/sub/".into(),
                size: Some(0),
            },
            ListedObject {
                key: "data/c.txt".into(),
                size: None,
            },
        ];
        let filter = SyncFilter {
            suffix: Some(".bin".into()),
            max_files: Some(1),
        };
        let plan = plan_sync(&SourceResolver::default(), &target, objects, &filter).unwrap();
        assert_eq!(plan.files.len(), 1);
        assert_eq!(plan.files[0].rel_path.as_str(), "a.bin");
        assert_eq!(plan.files[0].size, Some(1));

        let outside = vec![ListedObject {
            key: "other/x".into(),
            size: None,
        }];
        assert!(
            plan_sync(
                &SourceResolver::default(),
                &target,
                outside,
                &SyncFilter::default()
            )
            .is_err()
        );
        let unsafe_key = vec![ListedObject {
            key: "data/a b".into(),
            size: None,
        }];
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
