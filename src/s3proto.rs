//! Typed S3 multipart protocol values and XML replies, parsed once at the edge
//!
//! Bodies become domain values here ([`UploadId`], [`PartNumber`], [`ETag`], [`Crc64Nvme`]), so
//! the upload code never re-reads raw strings. Every success parser also recognizes an `<Error>`
//! document, because S3 can answer `CompleteMultipartUpload` with `200 OK`, whitespace while it
//! works, and then an error. Error documents keep only `Code` and `RequestId`, and only in a
//! safe character set: the rest of an error body can quote the string to sign

use std::collections::HashSet;
use std::fmt;
use std::num::NonZeroU16;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use eyre::{Result, WrapErr, bail, eyre};
use quick_xml::Reader;
use quick_xml::events::Event;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::checksum::Crc64Nvme;
use crate::sigv4::{civil_from_days, days_from_civil};
use crate::types::parse_decimal;

/// Elements nested deeper than this are refused; S3 replies are three levels deep
const MAX_DEPTH: usize = 16;

/// A multipart upload ID, opaque and non-empty, made of visible ASCII so it can go in a query
///
/// The ID is a capability: anyone holding it with the key's credentials can add parts, complete
/// or abort the upload. So it has no `Display`, its `Debug` is redacted, and it only reaches a
/// request through [`UploadId::as_str`]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct UploadId(String);

impl UploadId {
    /// The ID as S3 sent it, for request queries only
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for UploadId {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty() || text.len() > 1024 || !text.bytes().all(|b| b.is_ascii_graphic()) {
            bail!("malformed upload ID ({} bytes)", text.len());
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Debug for UploadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UploadId(<redacted>)")
    }
}

/// A part number, `1..=10000` as S3 allows
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartNumber(NonZeroU16);

impl PartNumber {
    /// The highest part number S3 accepts
    pub const MAX: u16 = 10_000;

    /// The first part
    pub const FIRST: Self = Self(NonZeroU16::MIN);

    /// The part number `number`, if it is in `1..=10000`
    pub fn new(number: u16) -> Option<Self> {
        NonZeroU16::new(number)
            .filter(|number| number.get() <= Self::MAX)
            .map(Self)
    }

    /// The number
    pub fn get(self) -> u16 {
        self.0.get()
    }

    /// The following part number, if there is one
    pub fn next(self) -> Option<Self> {
        Self::new(self.get() + 1)
    }
}

impl FromStr for PartNumber {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        parse_decimal(text)
            .and_then(|number| u16::try_from(number).ok())
            .and_then(Self::new)
            .ok_or_else(|| eyre!("part number {text:?} is not in 1..={}", Self::MAX))
    }
}

impl fmt::Display for PartNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Serialize for PartNumber {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u16(self.get())
    }
}

impl<'de> Deserialize<'de> for PartNumber {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let number = u16::deserialize(deserializer)?;
        Self::new(number).ok_or_else(|| {
            serde::de::Error::custom(format!("part number {number} is not in 1..={}", Self::MAX))
        })
    }
}

/// An entity tag exactly as S3 sent it, quotes included; opaque, since under SSE-KMS or for
/// multipart objects it is not an MD5 and only equality means anything
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ETag(String);

impl ETag {
    /// The raw value, for `If-Match` and the `CompleteMultipartUpload` body
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for ETag {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty()
            || text.len() > 1024
            || !text.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
        {
            bail!("malformed ETag ({} bytes)", text.len());
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for ETag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for ETag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ETag({})", self.0)
    }
}

impl Serialize for ETag {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for ETag {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// An object version ID from `x-amz-version-id`, opaque visible ASCII; S3 sends `null` for an
/// object written while versioning was off or suspended, which is kept as given
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct VersionId(String);

impl VersionId {
    /// The ID as S3 sent it
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for VersionId {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty() || text.len() > 1024 || !text.bytes().all(|b| b.is_ascii_graphic()) {
            bail!("malformed version ID ({} bytes)", text.len());
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for VersionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for VersionId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

/// How S3 computed an object's checksum
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ChecksumType {
    /// A checksum of the whole object's bytes, the same however it was split into parts
    FullObject,
    /// A checksum of the part checksums
    Composite,
}

impl FromStr for ChecksumType {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        match text {
            "FULL_OBJECT" => Ok(Self::FullObject),
            "COMPOSITE" => Ok(Self::Composite),
            other => bail!("unknown checksum type {other:?}"),
        }
    }
}

impl ChecksumType {
    /// The `x-amz-checksum-type` header value
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullObject => "FULL_OBJECT",
            Self::Composite => "COMPOSITE",
        }
    }
}

/// An S3 error code such as `NoSuchUpload`, limited to `[A-Za-z0-9._-]{1,64}`
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct S3ErrorCode(String);

impl S3ErrorCode {
    /// The code
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for S3ErrorCode {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if !is_safe_token(text, 64) {
            bail!("malformed S3 error code");
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for S3ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An S3 error document reduced to what is safe to log
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Error {
    /// The error code
    pub code: S3ErrorCode,
    /// The request ID, kept only when it is `[A-Za-z0-9._-]{1,128}`
    pub request_id: Option<String>,
}

impl S3Error {
    /// Parses an `<Error>` document; `None` for any other body (empty, HTML, another root, or a
    /// code outside the safe set)
    pub fn parse(body: &[u8]) -> Option<Self> {
        let root = Element::parse(body).ok()?;
        Self::from_element(&root).ok()
    }

    fn from_element(root: &Element) -> Result<Self> {
        if root.name != "Error" {
            bail!("expected <Error>, got <{}>", root.name);
        }
        Ok(Self {
            code: root.required("Code")?.parse()?,
            request_id: root
                .optional("RequestId")?
                .filter(|id| is_safe_token(id, 128))
                .map(str::to_string),
        })
    }

    /// Whether the same request is worth retrying: S3's internal errors and throttling, which it
    /// also reports inside a `200 OK` body
    pub fn is_transient(&self) -> bool {
        matches!(
            self.code.as_str(),
            "InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout"
        )
    }
}

impl fmt::Display for S3Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code.as_str())?;
        if let Some(id) = &self.request_id {
            write!(f, " (request ID {id})")?;
        }
        Ok(())
    }
}

/// A reply body that is either the expected result or an S3 error document
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum S3Reply<T> {
    /// The expected result
    Success(T),
    /// An `<Error>` document, possibly inside a `200 OK`
    Error(S3Error),
}

/// Parses a `CreateMultipartUpload` reply (`InitiateMultipartUploadResult`) into its upload ID
pub fn parse_initiate_multipart_upload(body: &[u8]) -> Result<S3Reply<UploadId>> {
    parse_reply(body, "InitiateMultipartUploadResult", |root| {
        root.required("UploadId")?.parse()
    })
}

/// A finished multipart upload
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedUpload {
    /// The object's ETag
    pub etag: ETag,
    /// The object's CRC-64/NVME, when the upload used it
    pub crc64nvme: Option<Crc64Nvme>,
    /// How that checksum was computed, when S3 says
    pub checksum_type: Option<ChecksumType>,
}

/// Parses a `CompleteMultipartUpload` reply. S3 can send `200 OK` and only later an `<Error>`
/// (after leading whitespace), so callers must handle [`S3Reply::Error`] even on a `200`
pub fn parse_complete_multipart_upload(body: &[u8]) -> Result<S3Reply<CompletedUpload>> {
    parse_reply(body, "CompleteMultipartUploadResult", |root| {
        Ok(CompletedUpload {
            etag: root.required("ETag")?.parse()?,
            crc64nvme: root
                .optional("ChecksumCRC64NVME")?
                .map(Crc64Nvme::from_base64)
                .transpose()?,
            checksum_type: root.optional("ChecksumType")?.map(str::parse).transpose()?,
        })
    })
}

/// One part as `ListParts` reports it
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedPart {
    /// The part number
    pub number: PartNumber,
    /// The part's ETag
    pub etag: ETag,
    /// The part's size in bytes
    pub size: u64,
    /// The part's CRC-64/NVME, when the upload used it
    pub crc64nvme: Option<Crc64Nvme>,
}

/// One `ListParts` page
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPartsPage {
    /// The upload the page belongs to
    pub upload_id: UploadId,
    /// The parts on this page, in ascending part order
    pub parts: Vec<ListedPart>,
    /// Where the next page starts (its `part-number-marker`), when the listing is truncated
    pub next_marker: Option<PartNumber>,
}

/// Parses a `ListPartsResult` page strictly: `IsTruncated` must be `true` or `false`, a
/// truncated page must carry parts and a `NextPartNumberMarker` at or past its last part, and
/// parts must ascend, so a cut-off or looping listing never passes for a complete one
pub fn parse_list_parts(body: &[u8]) -> Result<S3Reply<ListPartsPage>> {
    parse_reply(body, "ListPartsResult", |root| {
        let mut parts: Vec<ListedPart> = Vec::new();
        for part in root.children_named("Part") {
            let listed = ListedPart {
                number: part.required("PartNumber")?.parse()?,
                etag: part.required("ETag")?.parse()?,
                size: parse_decimal(part.required("Size")?)
                    .ok_or_else(|| eyre!("bad part Size"))?,
                crc64nvme: part
                    .optional("ChecksumCRC64NVME")?
                    .map(Crc64Nvme::from_base64)
                    .transpose()?,
            };
            if let Some(last) = parts.last()
                && last.number >= listed.number
            {
                bail!(
                    "ListParts lists part {} after part {}",
                    listed.number,
                    last.number
                );
            }
            parts.push(listed);
        }
        let truncated = match root.required("IsTruncated")? {
            "true" => true,
            "false" => false,
            other => bail!("bad IsTruncated {other:?} in ListParts"),
        };
        let next_marker = if truncated {
            let marker: PartNumber = root
                .optional("NextPartNumberMarker")?
                .ok_or_else(|| eyre!("ListParts is truncated but has no NextPartNumberMarker"))?
                .parse()?;
            let Some(last) = parts.last() else {
                bail!("ListParts is truncated but lists no parts");
            };
            // the next page starts after the marker, so a marker past the last listed part
            // would silently skip parts
            if marker != last.number {
                bail!(
                    "ListParts NextPartNumberMarker {marker} is not its last part {}",
                    last.number
                );
            }
            Some(marker)
        } else {
            None
        };
        Ok(ListPartsPage {
            upload_id: root.required("UploadId")?.parse()?,
            parts,
            next_marker,
        })
    })
}

/// A UTC instant to the millisecond, as S3 writes it (`2010-11-10T20:48:33.000Z`)
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct S3Timestamp(u64);

impl S3Timestamp {
    /// Milliseconds since the Unix epoch
    pub const fn from_unix_millis(millis: u64) -> Self {
        Self(millis)
    }

    /// Milliseconds since the Unix epoch
    pub const fn unix_millis(self) -> u64 {
        self.0
    }

    /// The current time; a clock before 1970 reads as the epoch
    pub fn now() -> Self {
        Self::from(SystemTime::now())
    }

    /// The instant `by` earlier, clamped at the epoch
    pub fn saturating_sub(self, by: Duration) -> Self {
        Self(
            self.0
                .saturating_sub(u64::try_from(by.as_millis()).unwrap_or(u64::MAX)),
        )
    }

    /// The instant `by` later, clamped at the largest representable one
    pub fn saturating_add(self, by: Duration) -> Self {
        Self(
            self.0
                .saturating_add(u64::try_from(by.as_millis()).unwrap_or(u64::MAX)),
        )
    }
}

impl From<SystemTime> for S3Timestamp {
    fn from(time: SystemTime) -> Self {
        let millis = time
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis());
        Self(u64::try_from(millis).unwrap_or(u64::MAX))
    }
}

impl FromStr for S3Timestamp {
    type Err = eyre::Report;

    /// Parses `YYYY-MM-DDTHH:MM:SS[.fff]Z`, the only form S3 lists times in
    fn from_str(text: &str) -> Result<Self> {
        let bad = || eyre!("timestamp {text:?} is not YYYY-MM-DDTHH:MM:SS[.fff]Z");
        let rest = text.strip_suffix('Z').ok_or_else(bad)?;
        let (date, time) = rest.split_once('T').ok_or_else(bad)?;
        let (clock, fraction) = time.split_once('.').unwrap_or((time, ""));
        let field = |part: &str, len: usize| {
            (part.len() == len && part.bytes().all(|b| b.is_ascii_digit()))
                .then(|| part.parse::<u32>().ok())
                .flatten()
                .ok_or_else(bad)
        };
        let date: Vec<&str> = date.split('-').collect();
        let clock: Vec<&str> = clock.split(':').collect();
        let ([year, month, day], [hour, minute, second]) = (date.as_slice(), clock.as_slice())
        else {
            return Err(bad());
        };
        let (year, month, day) = (field(year, 4)?, field(month, 2)?, field(day, 2)?);
        let (hour, minute, second) = (field(hour, 2)?, field(minute, 2)?, field(second, 2)?);
        if !(1..=12).contains(&month)
            || !(1..=31).contains(&day)
            || hour > 23
            || minute > 59
            || second > 60
            || fraction.len() > 9
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(bad());
        }
        let millis = fraction
            .bytes()
            .take(3)
            .chain(std::iter::repeat(b'0'))
            .take(3)
            .fold(0u64, |acc, digit| acc * 10 + u64::from(digit - b'0'));
        let days = days_from_civil(i64::from(year), month, day);
        let secs =
            days * 86_400 + i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second);
        let secs = u64::try_from(secs).map_err(|_| bad())?;
        Ok(Self(secs * 1000 + millis))
    }
}

impl fmt::Display for S3Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secs = self.0 / 1000;
        let (year, month, day) = civil_from_days(i64::try_from(secs / 86_400).unwrap_or(0));
        let rem = secs % 86_400;
        write!(
            f,
            "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
            rem / 3600,
            rem % 3600 / 60,
            rem % 60,
            self.0 % 1000
        )
    }
}

impl Serialize for S3Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for S3Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// One in-progress multipart upload as `ListMultipartUploads` reports it
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedUpload {
    /// The object key the upload will create, as listed (it may not be addressable here)
    pub key: String,
    /// The upload ID, a capability
    pub upload_id: UploadId,
    /// When `CreateMultipartUpload` ran, on the store's clock
    pub initiated: S3Timestamp,
}

/// Where the next `ListMultipartUploads` page starts
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadsMarker {
    /// `key-marker`
    pub key: String,
    /// `upload-id-marker`
    pub upload_id: UploadId,
}

/// One `ListMultipartUploads` page
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListUploadsPage {
    /// The uploads on this page, sorted by key and then by initiation
    pub uploads: Vec<ListedUpload>,
    /// Where the next page starts, when the listing is truncated
    pub next: Option<UploadsMarker>,
}

/// Parses a `ListMultipartUploadsResult` page strictly: `IsTruncated` must be `true` or
/// `false`, and a truncated page must carry uploads and both `NextKeyMarker` and
/// `NextUploadIdMarker`, so a cut-off listing never passes for a complete one
/// (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html>)
pub fn parse_list_multipart_uploads(body: &[u8]) -> Result<S3Reply<ListUploadsPage>> {
    parse_reply(body, "ListMultipartUploadsResult", |root| {
        let uploads = root
            .children_named("Upload")
            .map(|upload| {
                Ok(ListedUpload {
                    key: upload.required_exact("Key")?.to_string(),
                    upload_id: upload.required("UploadId")?.parse()?,
                    initiated: upload.required("Initiated")?.parse()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let truncated = match root.required("IsTruncated")? {
            "true" => true,
            "false" => false,
            other => bail!("bad IsTruncated {other:?} in ListMultipartUploads"),
        };
        let next = if truncated {
            if uploads.is_empty() {
                bail!("ListMultipartUploads is truncated but lists no uploads");
            }
            let key = root
                .optional_exact("NextKeyMarker")?
                .filter(|key| !key.is_empty())
                .ok_or_else(|| {
                    eyre!("ListMultipartUploads is truncated but has no NextKeyMarker")
                })?;
            let upload_id = root
                .optional("NextUploadIdMarker")?
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    eyre!("ListMultipartUploads is truncated but has no NextUploadIdMarker")
                })?
                .parse()?;
            Some(UploadsMarker {
                key: key.to_string(),
                upload_id,
            })
        } else {
            None
        };
        Ok(ListUploadsPage { uploads, next })
    })
}

/// One object as `ListObjectsV2` lists it
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketObject {
    /// The key, exactly as listed (it may begin or end with whitespace)
    pub key: String,
    /// The size in bytes
    pub size: u64,
    /// The object's ETag, when the listing gives a non-empty one
    pub etag: Option<ETag>,
    /// When the object was last written, on the store's clock, when the listing gives it
    pub last_modified: Option<S3Timestamp>,
}

/// One `ListObjectsV2` page
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListObjectsPage {
    /// The objects on this page, in the store's order
    pub objects: Vec<BucketObject>,
    /// The `continuation-token` of the next page, when the listing is truncated
    pub next_token: Option<String>,
}

/// Parses a `ListBucketResult` page strictly: the root must close, `IsTruncated` must be `true`
/// or `false`, a truncated page needs a non-empty `NextContinuationToken`, and every object
/// needs a non-empty `Key` and a `Size`, so a cut-off body never passes for the last page
/// (<https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html>)
///
/// Keys are taken as sent, so a page that says they are encoded (`EncodingType`, which is only
/// sent when the request asks for it) is refused rather than read as other keys
pub fn parse_list_objects(body: &[u8]) -> Result<S3Reply<ListObjectsPage>> {
    parse_reply(body, "ListBucketResult", |root| {
        if let Some(encoding) = root.optional("EncodingType")? {
            bail!("ListObjectsV2 sent keys in encoding {encoding:?}, which was not asked for");
        }
        let objects = root
            .children_named("Contents")
            .map(|object| {
                let key = object.required_exact("Key")?;
                if key.is_empty() {
                    bail!("ListObjectsV2 lists an object with an empty Key");
                }
                Ok(BucketObject {
                    key: key.to_string(),
                    size: parse_decimal(object.required("Size")?)
                        .ok_or_else(|| eyre!("bad object Size"))?,
                    etag: object
                        .optional("ETag")?
                        .filter(|etag| !etag.is_empty())
                        .map(str::parse)
                        .transpose()?,
                    last_modified: object
                        .optional("LastModified")?
                        .map(str::parse)
                        .transpose()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let truncated = match root.required("IsTruncated")? {
            "true" => true,
            "false" => false,
            other => bail!("bad IsTruncated {other:?} in ListObjectsV2"),
        };
        let next_token = if truncated {
            let token = root
                .optional_exact("NextContinuationToken")?
                .filter(|token| !token.is_empty())
                .ok_or_else(|| {
                    eyre!("ListObjectsV2 is truncated but has no NextContinuationToken")
                })?;
            Some(token.to_string())
        } else {
            None
        };
        Ok(ListObjectsPage {
            objects,
            next_token,
        })
    })
}

/// A `ListObjectsV2` listing of one prefix, walked page by page: which page to ask for next,
/// and a check of each page against the listing so far
///
/// A page whose keys fall outside the prefix is refused, and so is a continuation token seen
/// before, so a confused or looping store ends the listing with an error instead of running
/// forever
#[derive(Debug)]
pub(crate) struct ListObjectsCursor {
    prefix: String,
    next: NextListPage,
    seen_tokens: HashSet<String>,
}

/// The page a [`ListObjectsCursor`] asks for next
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NextListPage {
    /// The first page, which has no continuation token
    First,
    /// The page after this continuation token
    After(String),
    /// None: the last page was listed
    Finished,
}

impl NextListPage {
    /// The `continuation-token` of this page, `None` for the first page or once finished
    pub(crate) fn token(&self) -> Option<&str> {
        match self {
            Self::After(token) => Some(token),
            Self::First | Self::Finished => None,
        }
    }
}

impl ListObjectsCursor {
    /// A listing of every key that starts with `prefix`
    pub(crate) fn new(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_string(),
            next: NextListPage::First,
            seen_tokens: HashSet::new(),
        }
    }

    /// The page to request next
    pub(crate) fn next(&self) -> &NextListPage {
        &self.next
    }

    /// Takes the reply body of the page [`ListObjectsCursor::next`] named: its objects, after
    /// moving on to the page that follows it
    pub(crate) fn advance(&mut self, body: &[u8]) -> Result<Vec<BucketObject>> {
        if self.next == NextListPage::Finished {
            bail!("ListObjectsV2 listing already finished");
        }
        let page = match parse_list_objects(body)? {
            S3Reply::Success(page) => page,
            S3Reply::Error(error) => bail!("ListObjectsV2 failed: {error}"),
        };
        if let Some(object) = page
            .objects
            .iter()
            .find(|object| !object.key.starts_with(&self.prefix))
        {
            bail!(
                "ListObjectsV2 of prefix {:?} listed key {:?} outside it",
                self.prefix,
                object.key
            );
        }
        self.next = match page.next_token {
            None => NextListPage::Finished,
            Some(token) if !self.seen_tokens.insert(token.clone()) => {
                bail!("ListObjectsV2 repeated an earlier continuation token, so it would never end")
            }
            Some(token) => NextListPage::After(token),
        };
        Ok(page.objects)
    }
}

/// A part as listed in a `CompleteMultipartUpload` request
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletePart {
    /// The part number
    pub number: PartNumber,
    /// The ETag `UploadPart` returned for it
    pub etag: ETag,
    /// The part's CRC-64/NVME, when the upload used it
    pub crc64nvme: Option<Crc64Nvme>,
}

/// The `CompleteMultipartUpload` request body for `parts`, which must ascend
pub fn complete_multipart_upload_body(parts: &[CompletePart]) -> Result<String> {
    let mut body = String::from(
        r#"<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
    );
    let mut previous: Option<PartNumber> = None;
    for part in parts {
        if previous.is_some_and(|previous| previous >= part.number) {
            bail!(
                "complete parts must ascend; part {} is out of order",
                part.number
            );
        }
        previous = Some(part.number);
        body.push_str("<Part>");
        if let Some(crc) = part.crc64nvme {
            body.push_str(&format!("<ChecksumCRC64NVME>{crc}</ChecksumCRC64NVME>"));
        }
        body.push_str(&format!(
            "<ETag>{}</ETag><PartNumber>{}</PartNumber></Part>",
            escape_xml(part.etag.as_str()),
            part.number
        ));
    }
    body.push_str("</CompleteMultipartUpload>");
    Ok(body)
}

fn escape_xml(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn is_safe_token(text: &str, max: usize) -> bool {
    !text.is_empty()
        && text.len() <= max
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn parse_reply<T>(
    body: &[u8],
    expected_root: &str,
    parse: impl FnOnce(&Element) -> Result<T>,
) -> Result<S3Reply<T>> {
    let root = Element::parse(body)?;
    if root.name == "Error" {
        return Ok(S3Reply::Error(S3Error::from_element(&root)?));
    }
    if root.name != expected_root {
        bail!("expected <{expected_root}>, got <{}>", root.name);
    }
    parse(&root)
        .map(S3Reply::Success)
        .wrap_err_with(|| format!("malformed {expected_root}"))
}

/// A parsed XML element: its local name, its direct text and its child elements
#[derive(Debug, Default)]
struct Element {
    name: String,
    text: String,
    children: Vec<Element>,
}

impl Element {
    /// Parses a whole document strictly: one root that closes, nothing but whitespace, the
    /// declaration and comments around it, and only the five predefined entities
    fn parse(body: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(body).wrap_err("S3 reply is not UTF-8")?;
        let mut reader = Reader::from_str(text);
        let mut stack: Vec<Element> = Vec::new();
        let mut root = None;
        loop {
            let event = reader.read_event().wrap_err("malformed S3 reply XML")?;
            match event {
                Event::Start(start) | Event::Empty(start)
                    if root.is_some() || stack.len() >= MAX_DEPTH =>
                {
                    bail!(
                        "unexpected <{}> in S3 reply",
                        String::from_utf8_lossy(start.local_name().as_ref())
                    );
                }
                Event::Start(start) => stack.push(Element {
                    name: String::from_utf8_lossy(start.local_name().as_ref()).into_owned(),
                    ..Element::default()
                }),
                Event::Empty(start) => {
                    let element = Element {
                        name: String::from_utf8_lossy(start.local_name().as_ref()).into_owned(),
                        ..Element::default()
                    };
                    match stack.last_mut() {
                        Some(parent) => parent.children.push(element),
                        None => root = Some(element),
                    }
                }
                Event::End(_) => {
                    let element = stack.pop().ok_or_else(|| eyre!("stray end tag"))?;
                    match stack.last_mut() {
                        Some(parent) => parent.children.push(element),
                        None => root = Some(element),
                    }
                }
                Event::Text(chunk) => {
                    let chunk = chunk.decode()?;
                    match stack.last_mut() {
                        Some(element) => element.text.push_str(&chunk),
                        None if chunk.trim().is_empty() => {}
                        None => bail!("text outside the root element"),
                    }
                }
                Event::CData(chunk) => match stack.last_mut() {
                    Some(element) => element.text.push_str(&chunk.decode()?),
                    None => bail!("CDATA outside the root element"),
                },
                Event::GeneralRef(reference) => {
                    let element = stack
                        .last_mut()
                        .ok_or_else(|| eyre!("entity outside the root element"))?;
                    match reference.resolve_char_ref()? {
                        Some(ch) => element.text.push(ch),
                        None => element.text.push_str(match reference.decode()?.as_ref() {
                            "amp" => "&",
                            "lt" => "<",
                            "gt" => ">",
                            "quot" => "\"",
                            "apos" => "'",
                            other => bail!("undeclared entity &{other}; in S3 reply"),
                        }),
                    }
                }
                Event::DocType(_) => bail!("S3 reply has a DOCTYPE"),
                Event::Decl(_) | Event::Comment(_) | Event::PI(_) => {}
                Event::Eof => break,
            }
        }
        if !stack.is_empty() {
            bail!("S3 reply ended inside <{}>", stack[0].name);
        }
        root.ok_or_else(|| eyre!("S3 reply has no XML element"))
    }

    fn children_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Element> {
        self.children.iter().filter(move |child| child.name == name)
    }

    /// The trimmed text of child `name`: `None` when absent, an error when repeated, so a
    /// duplicate never passes for a missing field
    fn optional<'a>(&'a self, name: &'a str) -> Result<Option<&'a str>> {
        Ok(self.optional_exact(name)?.map(str::trim))
    }

    fn required<'a>(&'a self, name: &'a str) -> Result<&'a str> {
        self.optional(name)?
            .ok_or_else(|| eyre!("<{}> has no <{name}>", self.name))
    }

    /// The text of child `name` exactly as sent, for object keys, which may begin or end with
    /// whitespace; a field with elements inside is an error, since its text alone would drop
    /// them
    fn optional_exact<'a>(&'a self, name: &'a str) -> Result<Option<&'a str>> {
        let mut matches = self.children_named(name);
        let Some(first) = matches.next() else {
            return Ok(None);
        };
        if matches.next().is_some() {
            bail!("<{}> has more than one <{name}>", self.name);
        }
        if let Some(inner) = first.children.first() {
            bail!("<{name}> has an element <{}> inside", inner.name);
        }
        Ok(Some(&first.text))
    }

    fn required_exact<'a>(&'a self, name: &'a str) -> Result<&'a str> {
        self.optional_exact(name)?
            .ok_or_else(|| eyre!("<{}> has no <{name}>", self.name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NS: &str = r#"xmlns="http://s3.amazonaws.com/doc/2006-03-01/""#;

    #[test]
    fn initiate_reply_gives_the_upload_id() {
        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult {NS}><Bucket>b</Bucket><Key>k</Key><UploadId>VXBsb2Fk.SUQ-_x</UploadId></InitiateMultipartUploadResult>"#
        );
        assert_eq!(
            parse_initiate_multipart_upload(body.as_bytes()).unwrap(),
            S3Reply::Success("VXBsb2Fk.SUQ-_x".parse().unwrap())
        );
        let missing = format!(
            "<InitiateMultipartUploadResult {NS}><Bucket>b</Bucket></InitiateMultipartUploadResult>"
        );
        assert!(parse_initiate_multipart_upload(missing.as_bytes()).is_err());
        // a cut-off body never passes
        assert!(
            parse_initiate_multipart_upload(
                b"<InitiateMultipartUploadResult><UploadId>x</UploadId>"
            )
            .is_err()
        );
    }

    #[test]
    fn complete_reply_parses_etag_and_checksum() {
        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult {NS}><Location>https://b.s3.amazonaws.com/k</Location><Bucket>b</Bucket><Key>k</Key><ETag>&quot;3858f62230ac3c915f300c664312c11f-9&quot;</ETag><ChecksumCRC64NVME>rosUhgp5mIg=</ChecksumCRC64NVME><ChecksumType>FULL_OBJECT</ChecksumType></CompleteMultipartUploadResult>"#
        );
        let S3Reply::Success(done) = parse_complete_multipart_upload(body.as_bytes()).unwrap()
        else {
            panic!("expected success");
        };
        assert_eq!(done.etag.as_str(), "\"3858f62230ac3c915f300c664312c11f-9\"");
        assert_eq!(
            done.crc64nvme,
            Some(Crc64Nvme::from_u64(0xae8b_1486_0a79_9888))
        );
        assert_eq!(done.checksum_type, Some(ChecksumType::FullObject));
    }

    #[test]
    fn repeated_fields_are_errors_not_missing() {
        let doubled = format!(
            "<CompleteMultipartUploadResult {NS}><ETag>\"e\"</ETag><ChecksumCRC64NVME>rosUhgp5mIg=</ChecksumCRC64NVME><ChecksumCRC64NVME>bad</ChecksumCRC64NVME></CompleteMultipartUploadResult>"
        );
        assert!(parse_complete_multipart_upload(doubled.as_bytes()).is_err());
        let no_checksum = format!(
            "<CompleteMultipartUploadResult {NS}><ETag>\"e\"</ETag></CompleteMultipartUploadResult>"
        );
        let S3Reply::Success(done) =
            parse_complete_multipart_upload(no_checksum.as_bytes()).unwrap()
        else {
            panic!("expected success");
        };
        assert_eq!(done.crc64nvme, None);
    }

    #[test]
    fn complete_200_with_whitespace_then_error_is_an_error() {
        // S3 sends 200 at once, then whitespace while it assembles, then the outcome
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n{}<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><RequestId>656c76696e6727732072657175657374</RequestId><HostId>Uuag1LuByRx9e6j5Onimru9pO4ZVKnJ2Qz7/C1NPcfTWAtRPfTaOFg==</HostId></Error>",
            " \n".repeat(500)
        );
        let reply = parse_complete_multipart_upload(body.as_bytes()).unwrap();
        let S3Reply::Error(error) = reply else {
            panic!("expected an error, got {reply:?}");
        };
        assert_eq!(error.code.as_str(), "InternalError");
        assert_eq!(
            error.request_id.as_deref(),
            Some("656c76696e6727732072657175657374")
        );
        assert!(error.is_transient());

        let slow = b"  <Error><Code>SlowDown</Code></Error>";
        let S3Reply::Error(error) = parse_complete_multipart_upload(slow).unwrap() else {
            panic!("expected an error");
        };
        assert!(error.is_transient());

        let invalid = b"<Error><Code>InvalidPart</Code><RequestId>has space</RequestId></Error>";
        let S3Reply::Error(error) = parse_complete_multipart_upload(invalid).unwrap() else {
            panic!("expected an error");
        };
        assert!(!error.is_transient());
        assert_eq!(error.request_id, None);
        assert_eq!(error.to_string(), "InvalidPart");

        // whitespace alone (the connection died mid-wait) is not a result
        assert!(parse_complete_multipart_upload(b"   \n  ").is_err());
    }

    #[test]
    fn error_documents_keep_only_safe_fields() {
        let body = b"<Error><Code>SignatureDoesNotMatch</Code><Message>m</Message><StringToSign>SECRET</StringToSign><RequestId>R1</RequestId></Error>";
        let error = S3Error::parse(body).unwrap();
        assert_eq!(error.code.as_str(), "SignatureDoesNotMatch");
        assert_eq!(error.request_id.as_deref(), Some("R1"));
        assert!(!format!("{error:?}{error}").contains("SECRET"));
        for body in [
            &b"plain text"[..],
            b"<Error><Code>Bad Code</Code></Error>",
            b"<Error><Message>no code</Message></Error>",
            b"<NotAnError><Code>X</Code></NotAnError>",
            b"",
        ] {
            assert_eq!(
                S3Error::parse(body),
                None,
                "{}",
                String::from_utf8_lossy(body)
            );
        }
    }

    #[test]
    fn list_parts_pages_and_refuses_inconsistent_pages() {
        let page = |parts: &str, tail: &str| {
            format!(
                "<ListPartsResult {NS}><Bucket>b</Bucket><Key>k</Key><UploadId>U1</UploadId><PartNumberMarker>0</PartNumberMarker><MaxParts>2</MaxParts>{parts}{tail}</ListPartsResult>"
            )
        };
        let part = |number: u16, size: u64| {
            format!(
                "<Part><PartNumber>{number}</PartNumber><LastModified>2025-01-01T00:00:00.000Z</LastModified><ETag>\"e{number}\"</ETag><Size>{size}</Size><ChecksumCRC64NVME>rosUhgp5mIg=</ChecksumCRC64NVME></Part>"
            )
        };
        let first = page(
            &format!("{}{}", part(1, 5 << 20), part(2, 5 << 20)),
            "<NextPartNumberMarker>2</NextPartNumberMarker><IsTruncated>true</IsTruncated>",
        );
        let S3Reply::Success(listed) = parse_list_parts(first.as_bytes()).unwrap() else {
            panic!("expected a page");
        };
        assert_eq!(listed.upload_id.as_str(), "U1");
        assert_eq!(listed.next_marker, PartNumber::new(2));
        assert_eq!(listed.parts.len(), 2);
        assert_eq!(listed.parts[1].number.get(), 2);
        assert_eq!(listed.parts[1].etag.as_str(), "\"e2\"");
        assert_eq!(listed.parts[1].size, 5 << 20);
        assert_eq!(
            listed.parts[1].crc64nvme,
            Some(Crc64Nvme::from_u64(0xae8b_1486_0a79_9888))
        );

        // the last page: a NextPartNumberMarker of 0 (no parts) is fine when not truncated
        let last = page(
            "",
            "<NextPartNumberMarker>0</NextPartNumberMarker><IsTruncated>false</IsTruncated>",
        );
        let S3Reply::Success(listed) = parse_list_parts(last.as_bytes()).unwrap() else {
            panic!("expected a page");
        };
        assert!(listed.parts.is_empty() && listed.next_marker.is_none());

        for (parts, tail) in [
            // truncated without a marker
            (part(1, 1), "<IsTruncated>true</IsTruncated>".to_string()),
            // truncated with a marker past its last part, which would skip part 4
            (
                format!("{}{}", part(1, 1), part(3, 1)),
                "<NextPartNumberMarker>4</NextPartNumberMarker><IsTruncated>true</IsTruncated>"
                    .into(),
            ),
            // truncated with a marker that does not move past its parts
            (
                format!("{}{}", part(1, 1), part(3, 1)),
                "<NextPartNumberMarker>2</NextPartNumberMarker><IsTruncated>true</IsTruncated>"
                    .into(),
            ),
            // truncated without parts
            (
                String::new(),
                "<NextPartNumberMarker>4</NextPartNumberMarker><IsTruncated>true</IsTruncated>"
                    .into(),
            ),
            // descending parts
            (
                format!("{}{}", part(2, 1), part(1, 1)),
                "<IsTruncated>false</IsTruncated>".into(),
            ),
            // part 10001
            (part(10_001, 1), "<IsTruncated>false</IsTruncated>".into()),
            // no IsTruncated at all
            (part(1, 1), String::new()),
        ] {
            let body = page(&parts, &tail);
            assert!(parse_list_parts(body.as_bytes()).is_err(), "{body}");
        }
    }

    #[test]
    fn list_multipart_uploads_pages_and_refuses_cut_off_pages() {
        let upload = |key: &str, id: &str, at: &str| {
            format!(
                "<Upload><Key>{key}</Key><UploadId>{id}</UploadId><Initiator><ID>i</ID></Initiator><Owner><ID>o</ID></Owner><StorageClass>STANDARD</StorageClass><Initiated>{at}</Initiated></Upload>"
            )
        };
        let page = |uploads: &str, tail: &str| {
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult {NS}><Bucket>b</Bucket><KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker>{tail}<MaxUploads>2</MaxUploads>{uploads}</ListMultipartUploadsResult>"
            )
        };
        let first = page(
            &format!(
                "{}{}",
                upload("a &amp; b", "U1", "2010-11-10T20:48:33.000Z"),
                upload(" padded key ", "U2", "2010-11-10T20:49:33.250Z")
            ),
            "<NextKeyMarker> padded key </NextKeyMarker><NextUploadIdMarker>U2</NextUploadIdMarker><IsTruncated>true</IsTruncated>",
        );
        let S3Reply::Success(listed) = parse_list_multipart_uploads(first.as_bytes()).unwrap()
        else {
            panic!("expected a page");
        };
        assert_eq!(listed.uploads.len(), 2);
        assert_eq!(listed.uploads[0].key, "a & b");
        assert_eq!(listed.uploads[0].upload_id.as_str(), "U1");
        assert_eq!(listed.uploads[0].initiated.unix_millis(), 1_289_422_113_000);
        assert_eq!(listed.uploads[1].initiated.unix_millis(), 1_289_422_173_250);
        assert_eq!(
            listed.uploads[1].initiated.to_string(),
            "2010-11-10T20:49:33.250Z"
        );
        let next = listed.next.unwrap();
        // keys keep their whitespace, so an exact-key match and the next page still work
        assert_eq!(listed.uploads[1].key, " padded key ");
        assert_eq!(
            (next.key.as_str(), next.upload_id.as_str()),
            (" padded key ", "U2")
        );

        // the last page, empty markers and all
        let last = page(
            "",
            "<NextKeyMarker/><NextUploadIdMarker/><IsTruncated>false</IsTruncated>",
        );
        let S3Reply::Success(listed) = parse_list_multipart_uploads(last.as_bytes()).unwrap()
        else {
            panic!("expected a page");
        };
        assert!(listed.uploads.is_empty() && listed.next.is_none());

        let one = upload("k", "U1", "2010-11-10T20:48:33.000Z");
        for (uploads, tail) in [
            // truncated without markers
            (one.clone(), "<IsTruncated>true</IsTruncated>"),
            (
                one.clone(),
                "<NextKeyMarker>k</NextKeyMarker><NextUploadIdMarker></NextUploadIdMarker><IsTruncated>true</IsTruncated>",
            ),
            // truncated without uploads
            (
                String::new(),
                "<NextKeyMarker>k</NextKeyMarker><NextUploadIdMarker>U1</NextUploadIdMarker><IsTruncated>true</IsTruncated>",
            ),
            // no IsTruncated
            (one.clone(), ""),
            // a bad time
            (
                upload("k", "U1", "2010-11-10 20:48:33Z"),
                "<IsTruncated>false</IsTruncated>",
            ),
        ] {
            let body = page(&uploads, tail);
            assert!(
                parse_list_multipart_uploads(body.as_bytes()).is_err(),
                "{body}"
            );
        }
        let denied = b"<Error><Code>AccessDenied</Code></Error>";
        assert!(matches!(
            parse_list_multipart_uploads(denied).unwrap(),
            S3Reply::Error(_)
        ));
    }

    #[test]
    fn list_objects_pages_parse_strictly() {
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult {NS}><Name>b</Name><Prefix>p/</Prefix>
<KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>true</IsTruncated>
<Contents><Key>p/a&amp;b.txt</Key><LastModified>2025-01-01T00:00:00.000Z</LastModified><ETag>&quot;x&quot;</ETag><Size>12</Size></Contents>
<Contents><Key>p/dir/ </Key><ETag></ETag><Size>0</Size></Contents>
<NextContinuationToken>1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=</NextContinuationToken></ListBucketResult>"#
        );
        let S3Reply::Success(page) = parse_list_objects(xml.as_bytes()).unwrap() else {
            panic!("expected a page");
        };
        assert_eq!(
            page.objects,
            vec![
                BucketObject {
                    key: "p/a&b.txt".into(),
                    size: 12,
                    etag: Some("\"x\"".parse().unwrap()),
                    last_modified: Some("2025-01-01T00:00:00.000Z".parse().unwrap()),
                },
                // the key keeps its whitespace, and an empty ETag is none
                BucketObject {
                    key: "p/dir/ ".into(),
                    size: 0,
                    etag: None,
                    last_modified: None,
                },
            ]
        );
        assert_eq!(
            page.next_token.as_deref(),
            Some("1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=")
        );

        let last = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k</Key><Size>3</Size></Contents></ListBucketResult>";
        let S3Reply::Success(page) = parse_list_objects(last.as_bytes()).unwrap() else {
            panic!("expected a page");
        };
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.next_token, None);

        // S3 writes a control character in a key as is, or as a character reference, and
        // either reads back as the key
        let control = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>p/\u{1}a</Key><Size>1</Size></Contents><Contents><Key>p/&#1;b</Key><Size>1</Size></Contents></ListBucketResult>";
        let S3Reply::Success(page) = parse_list_objects(control.as_bytes()).unwrap() else {
            panic!("expected a page");
        };
        let keys: Vec<&str> = page
            .objects
            .iter()
            .map(|object| object.key.as_str())
            .collect();
        assert_eq!(keys, ["p/\u{1}a", "p/\u{1}b"]);
        let denied = b"<Error><Code>AccessDenied</Code></Error>";
        assert!(matches!(
            parse_list_objects(denied).unwrap(),
            S3Reply::Error(_)
        ));

        for body in [
            // a body cut off mid-listing must not pass for the last page
            last[..last.len() - "</ListBucketResult>".len()].to_string(),
            // a listing must say whether it is truncated, as true or false
            "<ListBucketResult><Contents><Key>k</Key><Size>3</Size></Contents></ListBucketResult>"
                .to_string(),
            "<ListBucketResult><IsTruncated>maybe</IsTruncated></ListBucketResult>".to_string(),
            // a truncated page needs a token
            "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>".to_string(),
            "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken/></ListBucketResult>"
                .to_string(),
            // every object needs a key and a size
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k</Key></Contents></ListBucketResult>"
                .to_string(),
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Size>1</Size></Contents></ListBucketResult>"
                .to_string(),
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k</Key><Size>-1</Size></Contents></ListBucketResult>"
                .to_string(),
            // an empty key, or elements inside a text field, would name another object
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key/><Size>1</Size></Contents></ListBucketResult>"
                .to_string(),
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>p/fi<x/>le</Key><Size>1</Size></Contents></ListBucketResult>"
                .to_string(),
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k</Key><Size>1<x/></Size></Contents></ListBucketResult>"
                .to_string(),
            // keys encoded without being asked for would read as other keys
            "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated><Contents><Key>test_file%283%29.png</Key><Size>1</Size></Contents></ListBucketResult>"
                .to_string(),
            // a second document after the first
            format!("{last}{last}"),
            "<ListAllMyBucketsResult/>".to_string(),
        ] {
            assert!(parse_list_objects(body.as_bytes()).is_err(), "{body}");
        }
    }

    #[test]
    fn a_list_objects_cursor_walks_pages_and_refuses_loops() {
        let page = |keys: &[&str], token: Option<&str>| {
            let contents: String = keys
                .iter()
                .map(|key| format!("<Contents><Key>{key}</Key><Size>1</Size></Contents>"))
                .collect();
            let tail = match token {
                Some(token) => format!(
                    "<IsTruncated>true</IsTruncated><NextContinuationToken>{token}</NextContinuationToken>"
                ),
                None => "<IsTruncated>false</IsTruncated>".to_string(),
            };
            format!("<ListBucketResult>{contents}{tail}</ListBucketResult>")
        };
        let keys = |objects: Vec<BucketObject>| -> Vec<String> {
            objects.into_iter().map(|object| object.key).collect()
        };

        let mut cursor = ListObjectsCursor::new("run/a.part-");
        assert_eq!(*cursor.next(), NextListPage::First);
        assert_eq!(cursor.next().token(), None);
        let first = cursor
            .advance(page(&["run/a.part-1", "run/a.part-2"], Some("t1")).as_bytes())
            .unwrap();
        assert_eq!(keys(first), ["run/a.part-1", "run/a.part-2"]);
        assert_eq!(cursor.next().token(), Some("t1"));
        // an empty truncated page moves on too
        assert!(
            cursor
                .advance(page(&[], Some("t2")).as_bytes())
                .unwrap()
                .is_empty()
        );
        let last = cursor
            .advance(page(&["run/a.part-3"], None).as_bytes())
            .unwrap();
        assert_eq!(keys(last), ["run/a.part-3"]);
        assert_eq!(*cursor.next(), NextListPage::Finished);
        assert!(cursor.advance(page(&[], None).as_bytes()).is_err());

        // a repeated token would loop forever
        let mut cursor = ListObjectsCursor::new("");
        cursor.advance(page(&["a"], Some("t1")).as_bytes()).unwrap();
        cursor.advance(page(&["b"], Some("t2")).as_bytes()).unwrap();
        let error = cursor
            .advance(page(&["c"], Some("t1")).as_bytes())
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("continuation token"),
            "{error:#}"
        );

        // a key outside the prefix means the store answered another listing
        let mut cursor = ListObjectsCursor::new("run/a.part-");
        let error = cursor
            .advance(page(&["run/b.part-1"], None).as_bytes())
            .unwrap_err();
        assert!(format!("{error:#}").contains("outside"), "{error:#}");

        // an error document fails the page
        let mut cursor = ListObjectsCursor::new("");
        assert!(
            cursor
                .advance(b"<Error><Code>NoSuchBucket</Code></Error>")
                .is_err()
        );
    }

    #[test]
    fn timestamps_round_trip_and_refuse_other_forms() {
        let at: S3Timestamp = "2026-12-01T00:00:00Z".parse().unwrap();
        assert_eq!(at.to_string(), "2026-12-01T00:00:00.000Z");
        assert_eq!(at.to_string().parse::<S3Timestamp>().unwrap(), at);
        let json = serde_json::to_string(&at).unwrap();
        assert_eq!(serde_json::from_str::<S3Timestamp>(&json).unwrap(), at);
        for bad in [
            "2026-12-01T00:00:00",
            "2026-13-01T00:00:00Z",
            "2026-12-01 00:00:00Z",
            "26-12-01T00:00:00Z",
            "2026-12-01T00:00:00.x Z",
            "",
        ] {
            assert!(bad.parse::<S3Timestamp>().is_err(), "{bad}");
        }
        assert_eq!(
            S3Timestamp::from_unix_millis(5_000)
                .saturating_sub(Duration::from_secs(10))
                .unix_millis(),
            0
        );
    }

    #[test]
    fn part_numbers_and_ids_parse_at_the_edge() {
        assert_eq!(PartNumber::new(1), Some(PartNumber::FIRST));
        assert_eq!("10000".parse::<PartNumber>().unwrap().get(), 10_000);
        for bad in ["0", "10001", "-1", "1.0", "", "65537"] {
            assert!(bad.parse::<PartNumber>().is_err(), "{bad}");
        }
        assert_eq!(PartNumber::new(10_000).unwrap().next(), None);
        assert!("".parse::<UploadId>().is_err());
        assert!("a b".parse::<UploadId>().is_err());
        assert!("".parse::<ETag>().is_err());
        assert!("\"a\nb\"".parse::<ETag>().is_err());
    }

    #[test]
    fn complete_body_escapes_etags_and_round_trips() {
        let parts = [
            CompletePart {
                number: PartNumber::new(1).unwrap(),
                etag: "\"a&b\"".parse().unwrap(),
                crc64nvme: Some(Crc64Nvme::from_u64(0xae8b_1486_0a79_9888)),
            },
            CompletePart {
                number: PartNumber::new(3).unwrap(),
                etag: "\"c\"".parse().unwrap(),
                crc64nvme: None,
            },
        ];
        let body = complete_multipart_upload_body(&parts).unwrap();
        assert_eq!(
            body,
            format!(
                "<CompleteMultipartUpload {NS}><Part><ChecksumCRC64NVME>rosUhgp5mIg=</ChecksumCRC64NVME><ETag>&quot;a&amp;b&quot;</ETag><PartNumber>1</PartNumber></Part><Part><ETag>&quot;c&quot;</ETag><PartNumber>3</PartNumber></Part></CompleteMultipartUpload>"
            )
        );
        let root = Element::parse(body.as_bytes()).unwrap();
        let etags: Vec<&str> = root
            .children_named("Part")
            .map(|part| part.required("ETag").unwrap())
            .collect();
        assert_eq!(etags, ["\"a&b\"", "\"c\""]);
        let reversed = [parts[1].clone(), parts[0].clone()];
        assert!(complete_multipart_upload_body(&reversed).is_err());
    }
}
