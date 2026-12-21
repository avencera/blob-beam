//! Boundary domain types: redacted URLs, SHA-256 digests, safe relative paths and byte ranges

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use eyre::{Result, bail, eyre};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use url::Url;

/// An `http`/`https` URL whose query string (signatures, tokens), fragment and userinfo never
/// reach `Display`, `Debug` or `Serialize`
///
/// The wrapped URL keeps the raw query exactly as given, so signed CloudFront, S3 and GCS URLs go
/// on the wire byte for byte; [`RedactedUrl::parse`] refuses a URL whose query the `url` crate
/// would re-encode, since a re-encoded signature would silently stop matching
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct RedactedUrl(Url);

impl RedactedUrl {
    /// Parses an absolute `http://` or `https://` URL, keeping its query verbatim
    pub fn parse(raw: &str) -> Result<Self> {
        let url = Url::parse(raw).map_err(|err| eyre!("invalid URL {}: {err}", redact_raw(raw)))?;
        if let Some(raw_query) = raw.split_once('?').map(|(_, rest)| rest) {
            let raw_query = raw_query
                .split_once('#')
                .map_or(raw_query, |(query, _)| query);
            if url.query() != Some(raw_query) {
                bail!(
                    "URL query of {} is not already percent-encoded, so it would be re-encoded and break any signature",
                    redact_raw(raw)
                );
            }
        }
        Self::from_url(url)
    }

    /// Wraps an already-parsed URL, requiring `http`/`https` and a host
    pub fn from_url(url: Url) -> Result<Self> {
        match url.scheme() {
            "http" | "https" => {}
            other => bail!("unsupported URL scheme {other:?}; expected http or https"),
        }
        if url.host_str().is_none_or(str::is_empty) {
            bail!("URL has no host");
        }
        Ok(Self(url))
    }

    /// The full URL including its secret query, for building requests only
    pub fn expose(&self) -> &Url {
        &self.0
    }

    /// Whether the URL carries a query string
    pub fn has_query(&self) -> bool {
        self.0.query().is_some_and(|query| !query.is_empty())
    }

    /// `scheme://host[:port]`, used to decide whether a redirect leaves the original origin
    pub fn origin_key(&self) -> String {
        origin_of(&self.0)
    }

    /// A stable identity of the object the URL names, safe to store: the BLAKE3 of scheme, host,
    /// port, path and the sorted query parameters that are not per-signing credentials
    ///
    /// Re-signing a CloudFront, S3 or GCS URL keeps the fingerprint, while `?id=1` and `?id=2`
    /// get different ones
    pub fn fingerprint(&self) -> Blake3Hex {
        let mut params: Vec<(String, String)> = self
            .0
            .query_pairs()
            .filter(|(key, _)| !is_ephemeral_query_key(key))
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        params.sort();
        let identity = (
            self.0.scheme(),
            self.0.host_str().unwrap_or_default(),
            self.0.port_or_known_default(),
            self.0.path(),
            params,
        );
        Blake3Hex::digest(&serde_json::to_vec(&identity).expect("tuples of strings serialize"))
    }

    /// Whether the query carries a signature or signing credential (`Signature`,
    /// `X-Amz-Signature`, `Policy`, `X-Goog-Signature`, `AWSAccessKeyId`)
    pub fn carries_signature(&self) -> bool {
        self.0.query_pairs().any(|(key, _)| {
            [
                "signature",
                "x-amz-signature",
                "policy",
                "x-goog-signature",
                "awsaccesskeyid",
            ]
            .iter()
            .any(|name| key.eq_ignore_ascii_case(name))
        })
    }

    /// The last non-empty path segment, percent-decoded, if any
    pub fn file_name(&self) -> Option<String> {
        let segment = self
            .0
            .path_segments()?
            .rev()
            .find(|segment| !segment.is_empty())?;
        Some(
            percent_encoding::percent_decode_str(segment)
                .decode_utf8_lossy()
                .into_owned(),
        )
    }
}

/// Query keys that change on every signing instead of naming the object (CloudFront, S3 SigV2 and
/// SigV4, GCS V2 and V4, generic `sig`/`token`), compared case-insensitively
fn is_ephemeral_query_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    matches!(
        key.as_str(),
        "policy"
            | "signature"
            | "key-pair-id"
            | "hash-algorithm"
            | "expires"
            | "awsaccesskeyid"
            | "googleaccessid"
            | "sig"
            | "token"
    ) || key.starts_with("x-amz-")
        || key.starts_with("x-goog-")
}

fn origin_of(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

/// Redacts a string that failed to parse as a URL: everything after the first `?` or `#` goes,
/// and so does anything before an `@` in the authority
fn redact_raw(raw: &str) -> String {
    let cut = raw.find(['?', '#']).unwrap_or(raw.len());
    let mut kept = raw[..cut].to_string();
    if let Some(scheme_end) = kept.find("://") {
        let authority_start = scheme_end + 3;
        let authority_end = kept[authority_start..]
            .find('/')
            .map_or(kept.len(), |index| authority_start + index);
        if let Some(at) = kept[authority_start..authority_end].rfind('@') {
            kept.replace_range(authority_start..=authority_start + at, "");
        }
    }
    if cut < raw.len() && raw[cut..].starts_with('?') {
        kept.push_str("?<redacted>");
    }
    kept
}

impl fmt::Display for RedactedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", origin_of(&self.0), self.0.path())?;
        if self.has_query() {
            f.write_str("?<redacted>")?;
        }
        Ok(())
    }
}

impl fmt::Debug for RedactedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RedactedUrl({self})")
    }
}

impl Serialize for RedactedUrl {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// Defines a 32-byte digest newtype parsed from exactly 64 lowercase hex characters
macro_rules! digest_hex {
    ($(#[$meta:meta])* $name:ident, $label:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name([u8; 32]);

        impl $name {
            /// Wraps raw digest bytes
            pub fn from_bytes(bytes: [u8; 32]) -> Self {
                Self(bytes)
            }

            /// The raw digest bytes
            pub fn as_bytes(&self) -> &[u8; 32] {
                &self.0
            }
        }

        impl FromStr for $name {
            type Err = eyre::Report;

            fn from_str(text: &str) -> Result<Self> {
                Ok(Self(parse_hex32(text, $label)?))
            }
        }

        impl TryFrom<String> for $name {
            type Error = eyre::Report;

            fn try_from(text: String) -> Result<Self> {
                text.parse()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&hex::encode(self.0))
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({self})", stringify!($name))
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                String::deserialize(deserializer)?.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

fn parse_hex32(text: &str, label: &str) -> Result<[u8; 32]> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        bail!("{label} must be 64 lowercase hex characters, got {text:?}");
    }
    let mut bytes = [0u8; 32];
    hex::decode_to_slice(text, &mut bytes)?;
    Ok(bytes)
}

digest_hex!(
    /// A SHA-256 digest parsed from exactly 64 lowercase hex characters
    Sha256Hex,
    "sha256"
);

digest_hex!(
    /// A BLAKE3 (256-bit) digest parsed from exactly 64 lowercase hex characters
    Blake3Hex,
    "blake3"
);

impl Sha256Hex {
    /// The SHA-256 digest of `data`
    pub fn digest(data: &[u8]) -> Self {
        Self(Sha256::digest(data).into())
    }
}

impl Blake3Hex {
    /// The BLAKE3 digest of `data`
    pub fn digest(data: &[u8]) -> Self {
        Self(*blake3::hash(data).as_bytes())
    }
}

/// The digest a downloaded or joined file must match before it is moved into place
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExpectedDigest {
    /// SHA-256, hashed sequentially
    Sha256(Sha256Hex),
    /// BLAKE3, read and hashed in bounded chunks on several threads (memory-mapped only with
    /// the `mmap` feature)
    Blake3(Blake3Hex),
}

impl ExpectedDigest {
    /// Builds the expectation from optional `sha256`/`blake3` values, refusing both at once
    pub fn from_options(
        sha256: Option<Sha256Hex>,
        blake3: Option<Blake3Hex>,
    ) -> Result<Option<Self>> {
        match (sha256, blake3) {
            (Some(_), Some(_)) => bail!("give at most one of sha256 and blake3"),
            (Some(sha256), None) => Ok(Some(Self::Sha256(sha256))),
            (None, Some(blake3)) => Ok(Some(Self::Blake3(blake3))),
            (None, None) => Ok(None),
        }
    }

    /// The algorithm name, `sha256` or `blake3`
    pub fn algorithm(&self) -> &'static str {
        match self {
            Self::Sha256(_) => "sha256",
            Self::Blake3(_) => "blake3",
        }
    }
}

impl fmt::Display for ExpectedDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sha256(digest) => write!(f, "sha256:{digest}"),
            Self::Blake3(digest) => write!(f, "blake3:{digest}"),
        }
    }
}

/// A relative path of `/`-separated `[A-Za-z0-9._-]+` segments with no `.` or `..` segment
///
/// Staged names, manifest paths and listed keys must all follow these rules, so a manifest
/// entry, `BLAKE3SUMS` line or listed key can never name a path outside the output directory.
/// This is a check of the text only; [`crate::bulk::check_no_symlinks`] checks the filesystem
/// for symlinks along the way
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SafeRelPath(String);

impl SafeRelPath {
    /// The path as a `/`-separated string
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The path joined under `root`
    pub fn join_under(&self, root: &Path) -> PathBuf {
        self.0
            .split('/')
            .fold(root.to_path_buf(), |path, segment| path.join(segment))
    }

    /// The path with `suffix` appended to its last segment, checked again
    pub fn with_suffix(&self, suffix: &str) -> Result<Self> {
        format!("{}{suffix}", self.0).parse()
    }
}

impl FromStr for SafeRelPath {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty() {
            bail!("relative path is empty");
        }
        for segment in text.split('/') {
            if segment.is_empty() {
                bail!("relative path {text:?} has an empty segment or a leading or trailing '/'");
            }
            if segment == "." || segment == ".." {
                bail!("relative path {text:?} has a '.' or '..' segment");
            }
            if let Some(bad) = segment
                .chars()
                .find(|ch| !(ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-')))
            {
                bail!(
                    "relative path {text:?} has {bad:?}; only letters, digits, '.', '_', '-' and '/' are allowed"
                );
            }
        }
        Ok(Self(text.to_string()))
    }
}

impl TryFrom<String> for SafeRelPath {
    type Error = eyre::Report;

    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

impl fmt::Display for SafeRelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for SafeRelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SafeRelPath({:?})", self.0)
    }
}

impl Serialize for SafeRelPath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for SafeRelPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// An inclusive, non-empty byte range `[start, end]`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteRange {
    start: u64,
    end: u64,
}

impl ByteRange {
    /// The range `[start, end]`, or `None` for an empty range or a length greater than `u64::MAX`
    pub fn new(start: u64, end: u64) -> Option<Self> {
        end.checked_sub(start)?.checked_add(1)?;
        Some(Self { start, end })
    }

    /// The first byte offset
    pub fn start(&self) -> u64 {
        self.start
    }

    /// The last byte offset, inclusive
    pub fn end(&self) -> u64 {
        self.end
    }

    /// The number of bytes covered, at least 1
    pub fn len(&self) -> u64 {
        self.end - self.start + 1
    }

    /// Always false: a `ByteRange` covers at least one byte
    pub fn is_empty(&self) -> bool {
        false
    }

    /// The `Range` request header value, `bytes={start}-{end}`
    pub fn header_value(&self) -> String {
        format!("bytes={}-{}", self.start, self.end)
    }
}

/// A parsed `Content-Range` response header
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentRange {
    /// `bytes {start}-{end}/{total}`, with `end < total`
    Bytes {
        /// The range the body holds
        range: ByteRange,
        /// The full object size
        total: u64,
    },
    /// `bytes */{total}`, sent with `416 Range Not Satisfiable`
    Unsatisfied {
        /// The full object size
        total: u64,
    },
}

impl FromStr for ContentRange {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let bad = || eyre!("malformed Content-Range {text:?}");
        let rest = text.strip_prefix("bytes ").ok_or_else(bad)?;
        let (span, total) = rest.split_once('/').ok_or_else(bad)?;
        let total = parse_decimal(total).ok_or_else(bad)?;
        if span == "*" {
            return Ok(Self::Unsatisfied { total });
        }
        let (start, end) = span.split_once('-').ok_or_else(bad)?;
        let range = ByteRange::new(
            parse_decimal(start).ok_or_else(bad)?,
            parse_decimal(end).ok_or_else(bad)?,
        )
        .ok_or_else(bad)?;
        if range.end >= total {
            return Err(bad());
        }
        Ok(Self::Bytes { range, total })
    }
}

/// Parses a plain run of ASCII digits, rejecting signs, spaces and overflow
pub(crate) fn parse_decimal(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// A byte count parsed from `123`, `4KiB`, `16MiB`, `2GiB`, `16M` or `1G` (binary units)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteSize(pub u64);

impl FromStr for ByteSize {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let trimmed = text.trim();
        let split = trimmed
            .find(|ch: char| !ch.is_ascii_digit())
            .unwrap_or(trimmed.len());
        let (digits, unit) = trimmed.split_at(split);
        let value = parse_decimal(digits).ok_or_else(|| eyre!("invalid size {text:?}"))?;
        let multiplier: u64 = match unit.trim().to_ascii_lowercase().as_str() {
            "" | "b" => 1,
            "k" | "kb" | "kib" => 1 << 10,
            "m" | "mb" | "mib" => 1 << 20,
            "g" | "gb" | "gib" => 1 << 30,
            other => bail!("unknown size unit {other:?} in {text:?}"),
        };
        value
            .checked_mul(multiplier)
            .map(Self)
            .ok_or_else(|| eyre!("size {text:?} overflows"))
    }
}

/// A duration parsed from `45`, `45s`, `500ms`, `2m`, `24h` or `7d`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurationArg(pub std::time::Duration);

impl FromStr for DurationArg {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        let trimmed = text.trim();
        let split = trimmed
            .find(|ch: char| !ch.is_ascii_digit())
            .unwrap_or(trimmed.len());
        let (digits, unit) = trimmed.split_at(split);
        let value = parse_decimal(digits).ok_or_else(|| eyre!("invalid duration {text:?}"))?;
        let duration = match unit {
            "" | "s" => std::time::Duration::from_secs(value),
            "ms" => std::time::Duration::from_millis(value),
            "m" => std::time::Duration::from_secs(value.saturating_mul(60)),
            "h" => std::time::Duration::from_secs(value.saturating_mul(3600)),
            "d" => std::time::Duration::from_secs(value.saturating_mul(86_400)),
            other => bail!("unknown duration unit {other:?} in {text:?}"),
        };
        if duration.is_zero() {
            bail!("duration must be positive");
        }
        Ok(Self(duration))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacted_url_hides_query_userinfo_and_fragment() {
        let url = RedactedUrl::parse(
            "https://user:pw@d1.cloudfront.net:8443/staging/run/a.bin?Policy=abc&Signature=SECRET-_~#frag",
        )
        .unwrap();
        assert_eq!(
            url.to_string(),
            "https://d1.cloudfront.net:8443/staging/run/a.bin?<redacted>"
        );
        assert_eq!(
            format!("{url:?}"),
            "RedactedUrl(https://d1.cloudfront.net:8443/staging/run/a.bin?<redacted>)"
        );
        assert_eq!(
            serde_json::to_string(&url).unwrap(),
            "\"https://d1.cloudfront.net:8443/staging/run/a.bin?<redacted>\""
        );
        assert_eq!(url.expose().query(), Some("Policy=abc&Signature=SECRET-_~"));
    }

    #[test]
    fn fingerprints_ignore_signatures_but_not_object_params() {
        let fp = |raw: &str| RedactedUrl::parse(raw).unwrap().fingerprint();
        assert_ne!(
            fp("https://h/download?id=1&sig=a"),
            fp("https://h/download?id=2&sig=a")
        );
        assert_eq!(
            fp("https://d1.cloudfront.net/r/a?Policy=P1&Signature=S1&Key-Pair-Id=K"),
            fp("https://d1.cloudfront.net/r/a?Policy=P2&Signature=S2&Key-Pair-Id=K2")
        );
        assert_eq!(
            fp("https://d1.cloudfront.net/r/a?Expires=1&Signature=S1&Key-Pair-Id=K"),
            fp("https://d1.cloudfront.net/r/a")
        );
        assert_eq!(
            fp("https://b.s3.amazonaws.com/k?X-Amz-Date=1&X-Amz-Signature=a&versionId=v1"),
            fp("https://b.s3.amazonaws.com/k?versionId=v1&x-amz-signature=b&X-Amz-Expires=9")
        );
        assert_ne!(
            fp("https://b.s3.amazonaws.com/k?versionId=v1"),
            fp("https://b.s3.amazonaws.com/k?versionId=v2")
        );
        assert_eq!(
            fp("https://storage.googleapis.com/b/o?X-Goog-Signature=a&GoogleAccessId=x"),
            fp("https://storage.googleapis.com/b/o")
        );
        assert_ne!(fp("https://h/a"), fp("https://h/b"));
        assert_ne!(fp("https://h/a"), fp("http://h/a"));
        assert_eq!(fp("https://h/a"), fp("https://h:443/a"));
        assert_ne!(fp("https://h/a"), fp("https://h:8443/a"));
    }

    #[test]
    fn signature_params_are_detected() {
        let signed = |raw: &str| RedactedUrl::parse(raw).unwrap().carries_signature();
        assert!(signed("https://h/a?Policy=p&Key-Pair-Id=k"));
        assert!(signed("https://h/a?x-amz-signature=s"));
        assert!(signed("https://h/a?X-Goog-Signature=s"));
        assert!(signed("https://h/a?AWSAccessKeyId=a&Signature=s&Expires=1"));
        assert!(!signed("https://h/a?id=1"));
        assert!(!signed("https://h/a"));
    }

    #[test]
    fn redacted_url_refuses_queries_it_would_reencode() {
        let err = RedactedUrl::parse("https://h/p?sig=a b&token=SECRET").unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("re-encoded"), "{message}");
        assert!(!message.contains("SECRET"), "{message}");
    }

    #[test]
    fn redact_raw_strips_userinfo_and_query() {
        assert_eq!(
            redact_raw("ht!tp://u:SECRET@h/p?x=SECRET"),
            "ht!tp://h/p?<redacted>"
        );
    }

    #[test]
    fn sha256_hex_is_strict() {
        let digest = Sha256Hex::digest(b"");
        assert_eq!(
            digest.to_string(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(digest.to_string().parse::<Sha256Hex>().unwrap(), digest);
        assert!(
            digest
                .to_string()
                .to_uppercase()
                .parse::<Sha256Hex>()
                .is_err()
        );
        assert!("abc".parse::<Sha256Hex>().is_err());
        assert_eq!(
            Blake3Hex::digest(b"").to_string(),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
        assert!(ExpectedDigest::from_options(Some(digest), Some(Blake3Hex::digest(b""))).is_err());
    }

    #[test]
    fn safe_rel_path_accepts_only_safe_segments() {
        for good in ["a", "a.bin", "sub/b_c-d.part-0001", "..a", "a..b/c"] {
            assert!(good.parse::<SafeRelPath>().is_ok(), "{good}");
        }
        for bad in [
            "", "/a", "a/", "a//b", ".", "..", "a/../b", "./a", "a/.", "a\\b", "a b", "a\0b", "ä",
        ] {
            assert!(bad.parse::<SafeRelPath>().is_err(), "{bad:?}");
        }
        let path: SafeRelPath = "x/y.bin".parse().unwrap();
        assert_eq!(
            path.join_under(Path::new("/out")),
            PathBuf::from("/out/x/y.bin")
        );
    }

    #[test]
    fn content_range_parses_strictly() {
        assert_eq!(
            "bytes 0-0/10".parse::<ContentRange>().unwrap(),
            ContentRange::Bytes {
                range: ByteRange::new(0, 0).unwrap(),
                total: 10
            }
        );
        assert_eq!(
            "bytes */0".parse::<ContentRange>().unwrap(),
            ContentRange::Unsatisfied { total: 0 }
        );
        for bad in [
            "bytes 0-10/10",
            "bytes 5-4/10",
            "bytes 0-1/*",
            "items 0-1/2",
            "bytes -1/2",
            "bytes 0-1/ 2",
        ] {
            assert!(bad.parse::<ContentRange>().is_err(), "{bad}");
        }
        let range = ByteRange::new(5, 9).unwrap();
        assert_eq!(ByteRange::new(0, u64::MAX), None);
        assert_eq!(ByteRange::new(1, u64::MAX).unwrap().len(), u64::MAX);
        assert_eq!(range.len(), 5);
        assert_eq!(range.header_value(), "bytes=5-9");
    }

    #[test]
    fn sizes_and_durations_parse() {
        assert_eq!("16MiB".parse::<ByteSize>().unwrap().0, 16 << 20);
        assert_eq!("4k".parse::<ByteSize>().unwrap().0, 4096);
        assert_eq!("123".parse::<ByteSize>().unwrap().0, 123);
        assert!("1.5G".parse::<ByteSize>().is_err());
        assert_eq!("45s".parse::<DurationArg>().unwrap().0.as_secs(), 45);
        assert_eq!("250ms".parse::<DurationArg>().unwrap().0.as_millis(), 250);
        assert_eq!("24h".parse::<DurationArg>().unwrap().0.as_secs(), 86_400);
        assert_eq!("7d".parse::<DurationArg>().unwrap().0.as_secs(), 604_800);
        assert!("3w".parse::<DurationArg>().is_err());
        assert!("0".parse::<DurationArg>().is_err());
    }
}
