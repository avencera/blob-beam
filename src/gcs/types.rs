//! Literal Cloud Storage names and immutable object versions

use std::collections::BTreeMap;
use std::fmt;
use std::net::Ipv4Addr;
use std::str::FromStr;

use eyre::{Result, bail, eyre};
use serde::{Deserialize, Serialize};

use crate::checksum::Crc32c;
use crate::gcs_auth::GcsAuth;
use crate::source::GcsObject;
use crate::types::parse_decimal;

/// A Cloud Storage bucket name
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GcsBucketName(String);

impl FromStr for GcsBucketName {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> Result<Self> {
        let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
        if !(3..=222).contains(&raw.len())
            || !raw
                .bytes()
                .all(|b| alnum(b) || matches!(b, b'.' | b'_' | b'-'))
            || !alnum(raw.as_bytes()[0])
            || !alnum(raw.as_bytes()[raw.len() - 1])
            || raw.split('.').any(|p| p.is_empty() || p.len() > 63)
            || raw.parse::<Ipv4Addr>().is_ok()
        {
            bail!("invalid Cloud Storage bucket name");
        }
        Ok(Self(raw.into()))
    }
}

impl GcsBucketName {
    /// The bucket name
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for GcsBucketName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A literal UTF-8 object name, before API-specific escaping
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GcsKey(String);

impl FromStr for GcsKey {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> Result<Self> {
        if !(1..=1024).contains(&raw.len())
            || raw.contains(['\0', '\r', '\n'])
            || raw.split('/').any(|s| matches!(s, "." | ".."))
        {
            bail!("invalid Cloud Storage object name");
        }
        Ok(Self(raw.into()))
    }
}

impl GcsKey {
    /// The name exactly as supplied
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for GcsKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A directory prefix including its trailing slash, or the bucket root
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcsPrefix(String);

impl GcsPrefix {
    /// Adds one slash if needed and preserves literal slashes in the name
    pub fn directory(raw: &str) -> Result<Self> {
        if raw.is_empty() {
            return Ok(Self::default());
        }
        let mut name = raw.to_owned();
        if !name.ends_with('/') {
            name.push('/');
        }
        Ok(Self(name.parse::<GcsKey>()?.0))
    }
    /// The normalized directory prefix
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A bucket and directory to list
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcsPrefixUrl {
    bucket: GcsBucketName,
    prefix: GcsPrefix,
}

impl FromStr for GcsPrefixUrl {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> Result<Self> {
        let rest = raw
            .strip_prefix("gs://")
            .ok_or_else(|| eyre!("expected gs://bucket/prefix"))?;
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        Ok(Self {
            bucket: bucket.parse()?,
            prefix: GcsPrefix::directory(prefix)?,
        })
    }
}

impl GcsPrefixUrl {
    /// The bucket
    pub fn bucket(&self) -> &GcsBucketName {
        &self.bucket
    }
    /// The directory
    pub fn prefix(&self) -> &GcsPrefix {
        &self.prefix
    }
}

/// A bucket with a credential source, independent of transport
#[derive(Clone, Debug)]
pub struct GcsBucketTarget {
    bucket: GcsBucketName,
    auth: GcsAuth,
}

impl GcsBucketTarget {
    /// Binds credentials to a bucket
    pub fn new(bucket: GcsBucketName, auth: GcsAuth) -> Self {
        Self { bucket, auth }
    }
    /// The bucket
    pub fn bucket(&self) -> &GcsBucketName {
        &self.bucket
    }
    /// The credential source
    pub fn auth(&self) -> &GcsAuth {
        &self.auth
    }
    /// An object in this bucket with the same credentials
    pub fn object(&self, key: GcsKey) -> GcsObjectTarget {
        GcsObjectTarget {
            identity: GcsObject {
                bucket: self.bucket.clone(),
                object: key,
            },
            auth: self.auth.clone(),
        }
    }
}

/// An object with a credential source
#[derive(Clone, Debug)]
pub struct GcsObjectTarget {
    identity: GcsObject,
    auth: GcsAuth,
}

impl GcsObjectTarget {
    /// The bucket and key
    pub fn identity(&self) -> &GcsObject {
        &self.identity
    }
    /// The credential source
    pub fn auth(&self) -> &GcsAuth {
        &self.auth
    }
}

/// A positive object generation representable by the signed Storage API field
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64")]
pub struct Generation(u64);

impl Generation {
    /// The numeric generation
    pub fn get(self) -> u64 {
        self.0
    }
}

impl TryFrom<u64> for Generation {
    type Error = eyre::Report;
    fn try_from(value: u64) -> Result<Self> {
        if value == 0 || value > i64::MAX as u64 {
            bail!("invalid GCS generation");
        }
        Ok(Self(value))
    }
}

impl FromStr for Generation {
    type Err = eyre::Report;
    fn from_str(text: &str) -> Result<Self> {
        parse_decimal(text)
            .ok_or_else(|| eyre!("expected decimal GCS generation"))?
            .try_into()
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The evidence for one stored version of an object
#[derive(Clone, PartialEq, Eq)]
pub struct GcsSnapshot {
    pub(super) identity: GcsObject,
    pub(super) generation: Generation,
    pub(super) stored_size: u64,
    pub(super) crc32c: Crc32c,
    pub(super) encoding: Option<String>,
    pub(super) metadata: BTreeMap<String, String>,
}

impl fmt::Debug for GcsSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcsSnapshot")
            .field("identity", &self.identity)
            .field("generation", &self.generation)
            .field("stored_size", &self.stored_size)
            .field("crc32c", &self.crc32c)
            .finish_non_exhaustive()
    }
}

impl GcsSnapshot {
    /// The bucket and key
    pub fn identity(&self) -> &GcsObject {
        &self.identity
    }
    /// The generation to guard on every data request
    pub fn generation(&self) -> Generation {
        self.generation
    }
    /// The length before decompression
    pub fn stored_size(&self) -> u64 {
        self.stored_size
    }
    /// The checksum of the entire stored object
    pub fn crc32c(&self) -> Crc32c {
        self.crc32c
    }
    /// The content encoding of the stored bytes
    pub fn encoding(&self) -> Option<&str> {
        self.encoding.as_deref()
    }
    /// Custom object metadata
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }
}

/// How a read selects a generation
#[derive(Clone, Debug)]
pub enum GcsSelection {
    /// Read the current generation
    Current,
    /// Require a specific generation
    Pinned(Generation),
    /// Require the version and checksum returned by a listing
    Listed(std::sync::Arc<GcsSnapshot>),
}

impl GcsSelection {
    /// The required generation, if any
    pub fn generation(&self) -> Option<Generation> {
        match self {
            Self::Current => None,
            Self::Pinned(g) => Some(*g),
            Self::Listed(s) => Some(s.generation),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{ObjectSource, SourceResolver};

    #[test]
    fn reads_existing_google_owned_buckets() {
        for bucket in [
            "google-research-datasets",
            "google-code-archive-downloads",
            "public-google-data",
        ] {
            let url = format!("gs://{bucket}/files");
            assert_eq!(
                url.parse::<GcsPrefixUrl>().unwrap().bucket().as_str(),
                bucket
            );
            assert_eq!(url.parse::<ObjectSource>().unwrap().display(), url);
        }
    }

    #[test]
    fn literal_names_and_generations() {
        let raw = "gs://my.bucket//a//文%2F?#";
        let source: ObjectSource = raw.parse().unwrap();
        assert_eq!(source.to_string(), raw);
        assert_eq!(
            SourceResolver::default()
                .resolve(&source)
                .unwrap()
                .url()
                .expose()
                .path(),
            "/my.bucket//a//%E6%96%87%252F%3F%23"
        );
        for bad in [
            "ab",
            "ABC",
            "x..y",
            "a/b",
            "127.0.0.1",
            "-abc",
            "abc_",
            &"a".repeat(64),
        ] {
            assert!(bad.parse::<GcsBucketName>().is_err());
        }
        for bad in [
            "",
            "x\0",
            "x\r",
            "x\n",
            "a/./b",
            "../foo",
            "x/..",
            &"é".repeat(513),
        ] {
            assert!(bad.parse::<GcsKey>().is_err());
        }
        assert_eq!(
            "gs://bucket"
                .parse::<GcsPrefixUrl>()
                .unwrap()
                .prefix()
                .as_str(),
            ""
        );
        for (s, want) in [("a", "a/"), ("a//", "a//"), ("文%?#", "文%?#/")] {
            assert_eq!(GcsPrefix::directory(s).unwrap().as_str(), want);
        }
        assert_eq!(
            "9223372036854775807".parse::<Generation>().unwrap().get(),
            i64::MAX as u64
        );
        for bad in ["0", "-1", "+1", "9223372036854775808", " 2"] {
            assert!(bad.parse::<Generation>().is_err());
        }
    }
}
