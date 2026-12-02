//! `sync`: bulk download of an S3 / S3-compatible prefix, listed with `ListObjectsV2` or given
//! as a keys file

use std::collections::HashSet;
use std::path::Path;

use eyre::{Result, WrapErr, bail, eyre};
use quick_xml::Reader;
use quick_xml::events::Event;

use crate::bulk::{BulkFile, BulkPlan};
use crate::engine::{Fetcher, Verification};
use crate::source::{BucketName, RemoteObject, S3Key, S3Object, S3Prefix, SourceResolver};
use crate::transport::ObjectReply;
use crate::types::{SafeRelPath, parse_decimal};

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

/// One listed object
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    /// The key
    pub key: String,
    /// The size, if the listing gave it
    pub size: Option<u64>,
}

/// One `ListObjectsV2` page
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    /// The objects on this page
    pub objects: Vec<ListedObject>,
    /// The token for the next page when the listing is truncated
    pub next_token: Option<String>,
}

/// Parses a `ListBucketResult` page strictly: the root must close and `IsTruncated` must be
/// `true` or `false`, so a cut-off body never passes for the last page, and a truncated page
/// needs a continuation token
pub fn parse_list_page(xml: &str) -> Result<ListPage> {
    let mut reader = Reader::from_str(xml);
    let mut path: Vec<String> = Vec::new();
    let mut text = String::new();
    let mut objects = Vec::new();
    let mut current: Option<(Option<String>, Option<u64>)> = None;
    let mut truncated = None;
    let mut next_token = None;
    let mut saw_root = false;
    let mut closed = false;
    loop {
        match reader
            .read_event()
            .wrap_err("malformed ListObjectsV2 XML")?
        {
            Event::Start(start) => {
                let name = String::from_utf8_lossy(start.local_name().as_ref()).into_owned();
                if closed {
                    bail!("listing has <{name}> after </ListBucketResult>");
                }
                if path.is_empty() {
                    if name != "ListBucketResult" {
                        bail!("expected ListBucketResult, got <{name}>");
                    }
                    saw_root = true;
                }
                if path.len() == 1 && name == "Contents" {
                    current = Some((None, None));
                }
                path.push(name);
                text.clear();
            }
            Event::Text(chunk) => text.push_str(&chunk.decode()?),
            Event::CData(chunk) => text.push_str(&chunk.decode()?),
            Event::GeneralRef(reference) => match reference.resolve_char_ref()? {
                Some(ch) => text.push(ch),
                None => text.push_str(match reference.decode()?.as_ref() {
                    "amp" => "&",
                    "lt" => "<",
                    "gt" => ">",
                    "quot" => "\"",
                    "apos" => "'",
                    other => bail!("undeclared entity &{other}; in listing"),
                }),
            },
            Event::End(_) => {
                let depth = path.len();
                let name = path.pop().unwrap_or_default();
                match (depth, name.as_str()) {
                    (1, _) => closed = true,
                    (2, "IsTruncated") => {
                        truncated = Some(match text.trim() {
                            "true" => true,
                            "false" => false,
                            other => bail!("bad IsTruncated {other:?} in listing"),
                        });
                    }
                    (2, "NextContinuationToken") => next_token = Some(text.clone()),
                    (3, "Key") => {
                        if let Some(current) = current.as_mut() {
                            current.0 = Some(text.clone());
                        }
                    }
                    (3, "Size") => {
                        if let Some(current) = current.as_mut() {
                            current.1 = Some(
                                parse_decimal(text.trim())
                                    .ok_or_else(|| eyre!("bad Size {text:?}"))?,
                            );
                        }
                    }
                    (2, "Contents") => {
                        let (key, size) = current.take().unwrap_or_default();
                        objects.push(ListedObject {
                            key: key.ok_or_else(|| eyre!("Contents without Key"))?,
                            size,
                        });
                    }
                    _ => {}
                }
                text.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }
    if !saw_root {
        bail!("listing has no ListBucketResult");
    }
    if !closed {
        bail!("listing ended before </ListBucketResult>");
    }
    let truncated = truncated.ok_or_else(|| eyre!("listing has no IsTruncated"))?;
    if truncated && next_token.is_none() {
        bail!("listing is truncated but has no NextContinuationToken");
    }
    Ok(ListPage {
        objects,
        next_token: if truncated { next_token } else { None },
    })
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
    let mut token: Option<String> = None;
    let mut seen_tokens = HashSet::new();
    loop {
        let object = RemoteObject::new(
            resolver
                .s3_endpoint
                .list_url(&target.bucket, &target.prefix, token.as_deref())?,
            resolver.s3_request_auth(),
        );
        let body = fetcher
            .fetch_bytes(&object, MAX_PAGE_BYTES)
            .await
            .and_then(ObjectReply::into_found)
            .wrap_err_with(|| {
                format!("listing s3://{}/{}", target.bucket, target.prefix.as_str())
            })?;
        let page = parse_list_page(std::str::from_utf8(&body).wrap_err("listing is not UTF-8")?)?;
        kept += page
            .objects
            .iter()
            .filter(|object| filter.keeps(&object.key))
            .count();
        objects.extend(page.objects);
        if filter.max_files.is_some_and(|max| kept >= max) {
            return Ok(objects);
        }
        match page.next_token {
            Some(next) if !seen_tokens.insert(next.clone()) => {
                bail!("listing repeated an earlier continuation token, so it would never end")
            }
            Some(next) => token = Some(next),
            None => return Ok(objects),
        }
    }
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
    fn parses_list_pages() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>p/</Prefix>
<KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>true</IsTruncated>
<Contents><Key>p/a&amp;b.txt</Key><LastModified>2025-01-01T00:00:00.000Z</LastModified><ETag>&quot;x&quot;</ETag><Size>12</Size></Contents>
<Contents><Key>p/dir/</Key><Size>0</Size></Contents>
<NextContinuationToken>1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=</NextContinuationToken></ListBucketResult>"#;
        let page = parse_list_page(xml).unwrap();
        assert_eq!(
            page.objects,
            vec![
                ListedObject {
                    key: "p/a&b.txt".into(),
                    size: Some(12)
                },
                ListedObject {
                    key: "p/dir/".into(),
                    size: Some(0)
                },
            ]
        );
        assert_eq!(
            page.next_token.as_deref(),
            Some("1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=")
        );
        assert!(parse_list_page("<Error><Code>AccessDenied</Code></Error>").is_err());
        assert!(
            parse_list_page("<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>")
                .is_err()
        );
        let last = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k</Key></Contents></ListBucketResult>";
        assert_eq!(parse_list_page(last).unwrap().objects.len(), 1);
        // a body cut off mid-listing must not pass for the last page
        let cut = &last[..last.len() - "</ListBucketResult>".len()];
        assert!(parse_list_page(cut).is_err());
        // a listing must say whether it is truncated, as true or false
        assert!(
            parse_list_page(
                "<ListBucketResult><Contents><Key>k</Key></Contents></ListBucketResult>"
            )
            .is_err()
        );
        assert!(
            parse_list_page(
                "<ListBucketResult><IsTruncated>maybe</IsTruncated></ListBucketResult>"
            )
            .is_err()
        );
        assert!(
            parse_list_page(&format!(
                "{last}<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
            ))
            .is_err()
        );
    }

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
