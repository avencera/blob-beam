//! User metadata (`x-amz-meta-*`) parsed against S3's rules, and the write marker that lets an
//! upload recognize its own object after an ambiguous reply

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use eyre::{Result, bail, eyre};
use http::{HeaderMap, HeaderName, HeaderValue};
use rand::Rng;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The prefix S3 user-metadata headers carry
pub const META_PREFIX: &str = "x-amz-meta-";

/// The user-metadata name of the [`WriteMarker`]
pub const WRITE_MARKER_NAME: &str = "blob-beam-write";

/// Names under this prefix belong to blob-beam
const RESERVED_PREFIX: &str = "blob-beam-";

/// S3's limit on all user metadata of one object: the UTF-8 bytes of every key and value
/// (<https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html>)
pub const USER_METADATA_LIMIT: usize = 2048;

/// The size of one entry as counted against [`USER_METADATA_LIMIT`]; whether S3 counts the
/// `x-amz-meta-` prefix is not documented, so it is counted, which can only err on the safe side
fn entry_size(name: &str, value: &str) -> usize {
    META_PREFIX.len() + name.len() + value.len()
}

/// A validated S3 user-metadata name (without the `x-amz-meta-` prefix): lowercase `[a-z0-9._-]`,
/// 1–128 bytes, starting with a letter or digit, and not under the reserved `blob-beam-` prefix
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MetadataName(String);

impl MetadataName {
    /// Parses and lowercases `raw` against S3's user-metadata naming rules
    pub fn new(raw: &str) -> Result<Self> {
        let name = raw.to_ascii_lowercase();
        if name.is_empty()
            || name.len() > 128
            || !name.starts_with(|ch: char| ch.is_ascii_alphanumeric())
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            bail!(
                "metadata name {name:?} must be letters, digits, '.', '_' and '-', starting with a letter or digit"
            );
        }
        if name.starts_with(RESERVED_PREFIX) {
            bail!("metadata names starting with {RESERVED_PREFIX:?} are reserved");
        }
        Ok(Self(name))
    }

    /// The lowercase metadata name, without `x-amz-meta-`
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for MetadataName {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        Self::new(text)
    }
}

impl fmt::Display for MetadataName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for MetadataName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MetadataName({:?})", self.0)
    }
}

impl Serialize for MetadataName {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for MetadataName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// User metadata for a new object: lowercase names of `[a-z0-9._-]` (S3 stores names
/// lowercase), printable US-ASCII values without edge whitespace (HTTP would trim it), at most
/// 2 KB in all once the write marker is added, and no `blob-beam-*` names
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectMetadata(
    BTreeMap<String, String>,
    pub(super) BTreeMap<ContentHeader, String>,
);

/// An object property with an HTTP header and a Cloud Storage JSON field
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ContentHeader {
    /// Media type
    Type,
    /// Stored encoding
    Encoding,
    /// Content language
    Language,
    /// Download disposition
    Disposition,
    /// Cache policy
    CacheControl,
}
impl ContentHeader {
    pub(super) fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::Type => ("content-type", "contentType"),
            Self::Encoding => ("content-encoding", "contentEncoding"),
            Self::Language => ("content-language", "contentLanguage"),
            Self::Disposition => ("content-disposition", "contentDisposition"),
            Self::CacheControl => ("cache-control", "cacheControl"),
        }
    }
}

impl ObjectMetadata {
    /// No metadata
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a Cloud Storage content property, separate from custom metadata
    pub fn set_content_header(&mut self, name: ContentHeader, value: &str) -> Result<()> {
        if value.is_empty()
            || value.trim() != value
            || !value.bytes().all(|b| (b' '..=b'~').contains(&b))
        {
            bail!("invalid content header value")
        }
        self.1.insert(name, value.into());
        Ok(())
    }

    /// Adds `name` (without the `x-amz-meta-` prefix, any case) set to `value`
    pub fn insert(&mut self, name: &str, value: &str) -> Result<()> {
        let name = MetadataName::new(name)?;
        if !value.bytes().all(|byte| (b' '..=b'~').contains(&byte)) || value.trim() != value {
            bail!(
                "metadata value for {:?} must be printable US-ASCII without leading or trailing spaces",
                name.as_str()
            );
        }
        if self.0.contains_key(name.as_str()) {
            bail!("metadata name {:?} is given twice", name.as_str());
        }
        let total = self.size() + entry_size(name.as_str(), value) + WriteMarker::ENTRY_SIZE;
        if total > USER_METADATA_LIMIT {
            bail!(
                "user metadata would be {total} bytes with blob-beam's write marker; S3 allows {USER_METADATA_LIMIT}"
            );
        }
        self.0.insert(name.0, value.to_string());
        Ok(())
    }

    /// Checks that inserting all `extra` `(name, value_len)` entries later (for example,
    /// computed 64-byte BLAKE3 hex digests) will neither collide with existing keys nor exceed
    /// [`USER_METADATA_LIMIT`]
    pub(crate) fn check_additional(&self, extra: &[(&MetadataName, usize)]) -> Result<()> {
        let mut added = 0usize;
        for (index, (name, value_len)) in extra.iter().enumerate() {
            if self.0.contains_key(name.as_str()) {
                bail!(
                    "metadata name {:?} is already set on the object",
                    name.as_str()
                );
            }
            if extra[..index].iter().any(|(prev, _)| prev == name) {
                bail!("metadata name {:?} is requested twice", name.as_str());
            }
            added += META_PREFIX.len() + name.as_str().len() + *value_len;
        }
        let total = self.size() + added + WriteMarker::ENTRY_SIZE;
        if total > USER_METADATA_LIMIT {
            bail!(
                "user metadata would be {total} bytes with computed digests and blob-beam's write marker; S3 allows {USER_METADATA_LIMIT}"
            );
        }
        Ok(())
    }

    /// Parses `name=value`, as `--meta` takes it
    pub fn insert_pair(&mut self, pair: &str) -> Result<()> {
        let (name, value) = pair
            .split_once('=')
            .ok_or_else(|| eyre!("metadata {pair:?} is not name=value"))?;
        self.insert(name, value)
    }

    /// The entries, by name
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// Whether there are no entries
    pub fn is_empty(&self) -> bool {
        self.0.is_empty() && self.1.is_empty()
    }

    /// A BLAKE3 of every entry, for telling two runs' metadata apart without storing it
    pub(crate) fn fingerprint(&self) -> crate::types::Blake3Hex {
        let mut hasher = blake3::Hasher::new();
        for (name, value) in self.iter() {
            for field in [name, value] {
                hasher.update(&(field.len() as u64).to_le_bytes());
                hasher.update(field.as_bytes());
            }
        }
        crate::types::Blake3Hex::from_bytes(*hasher.finalize().as_bytes())
    }

    /// Whether `stored` (a `HeadObject`'s metadata by lowercase name) has every entry with the
    /// same value; entries only `stored` has are not compared
    pub(crate) fn is_carried_by(&self, stored: &BTreeMap<String, String>) -> bool {
        self.0
            .iter()
            .all(|(name, value)| stored.get(name) == Some(value))
    }

    fn size(&self) -> usize {
        self.0
            .iter()
            .map(|(name, value)| entry_size(name, value))
            .sum()
    }

    /// Adds every entry plus `marker` to `headers`
    pub(crate) fn apply(&self, marker: &WriteMarker, headers: &mut HeaderMap) -> Result<()> {
        let entries = self.iter().chain([(WRITE_MARKER_NAME, marker.as_str())]);
        for (name, value) in entries {
            headers.insert(
                HeaderName::from_bytes(format!("{META_PREFIX}{name}").as_bytes())?,
                HeaderValue::from_str(value)?,
            );
        }
        Ok(())
    }
}

/// A random UUID (version 4) sent as `x-amz-meta-blob-beam-write` with every new object, so
/// after a lost reply an upload can tell its own object from anyone else's
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct WriteMarker(String);

impl WriteMarker {
    /// What the marker adds to the user-metadata size
    const ENTRY_SIZE: usize = META_PREFIX.len() + WRITE_MARKER_NAME.len() + 36;

    /// A fresh marker
    pub fn new() -> Self {
        let mut bytes: [u8; 16] = rand::rng().random();
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let hex = hex::encode(bytes);
        Self(format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        ))
    }

    /// The marker text
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for WriteMarker {
    fn default() -> Self {
        Self::new()
    }
}

impl FromStr for WriteMarker {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let shape_ok = text.len() == 36
            && text.bytes().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
            });
        if !shape_ok {
            bail!("write marker {text:?} is not a lowercase UUID");
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for WriteMarker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for WriteMarker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WriteMarker({})", self.0)
    }
}

impl Serialize for WriteMarker {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for WriteMarker {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_is_parsed_once_with_the_marker_counted() {
        let mut meta = ObjectMetadata::new();
        meta.insert_pair("Run-ID=abc 123").unwrap();
        assert_eq!(meta.iter().collect::<Vec<_>>(), [("run-id", "abc 123")]);
        for bad in [
            "=v",
            "a b=v",
            "-a=v",
            "blob-beam-write=x",
            "k= v",
            "k=caf\u{e9}",
            "run-id=again",
            "novalue",
        ] {
            assert!(meta.insert_pair(bad).is_err(), "{bad}");
        }
        // the limit leaves room for the marker
        let room = USER_METADATA_LIMIT - WriteMarker::ENTRY_SIZE - entry_size("run-id", "abc 123");
        let fits = "v".repeat(room - entry_size("big", ""));
        meta.clone().insert("big", &fits).unwrap();
        assert!(meta.insert("big", &format!("{fits}v")).is_err());

        let marker = WriteMarker::new();
        assert_eq!(marker.as_str().parse::<WriteMarker>().unwrap(), marker);
        assert_eq!(&marker.as_str()[14..15], "4");
        assert_ne!(WriteMarker::new(), marker);
        let mut headers = HeaderMap::new();
        meta.apply(&marker, &mut headers).unwrap();
        assert_eq!(headers["x-amz-meta-run-id"], "abc 123");
        assert_eq!(headers["x-amz-meta-blob-beam-write"], marker.as_str());
    }
}
