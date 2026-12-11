//! Provider profiles and the size types an upload is planned with, each parsed once against the
//! provider's limits so the planner never re-checks a raw number

use std::fmt;
use std::num::NonZeroU64;
use std::str::FromStr;

use eyre::{Result, WrapErr, bail, eyre};
use http::header::{IF_MATCH, IF_NONE_MATCH};
use http::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use url::Host;

use crate::s3proto::{ETag, PartNumber};
use crate::source::S3Endpoint;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;
const TIB: u64 = 1 << 40;

/// The smallest part S3 accepts, except for the last part of an upload
pub const MIN_PART_SIZE: u64 = 5 * MIB;

/// The largest part S3 accepts
pub const MAX_PART_SIZE: u64 = 5 * GIB;

/// The most parts one multipart upload may have
pub const MAX_PARTS: u16 = PartNumber::MAX;

/// The largest single `PutObject` S3 accepts
pub const MAX_SINGLE_PUT: u64 = 5 * GIB;

/// Provider limits for planning and reporting
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    /// Amazon S3
    Aws,
    /// Cloudflare R2
    R2,
    /// MinIO
    MinIo,
    /// Another S3 implementation
    Other,
    /// Native Google Cloud Storage
    Gcs,
}

impl From<S3Provider> for Provider {
    fn from(provider: S3Provider) -> Self {
        match provider {
            S3Provider::Aws => Self::Aws,
            S3Provider::R2 => Self::R2,
            S3Provider::MinIo => Self::MinIo,
            S3Provider::Other => Self::Other,
        }
    }
}

/// The S3 implementation behind an endpoint, which decides what an upload may rely on
///
/// | | checksum default | conditional writes |
/// |---|---|---|
/// | AWS | CRC64NVME | yes |
/// | R2 | none | yes |
/// | MinIO | none | yes |
/// | Other | none | refused |
///
/// Every provider takes parts of at least 5 MiB and at most 10,000 of them. R2 caps one request
/// (a `PutObject` or a part) at 5 GiB less 5 MiB and an object at 5 TiB less 5 GiB
/// (<https://developers.cloudflare.com/r2/platform/limits/>); the others take 5 GiB requests and
/// whatever 10,000 of them make (see [`Provider::max_request`]). CRC64NVME on R2 and MinIO is
/// untested, so it is used there only when asked for. R2's conditional `PutObject` and
/// `CompleteMultipartUpload` are from Cloudflare's S3 API page
/// (<https://developers.cloudflare.com/r2/api/s3/api/>); MinIO's are from MinIO's own
/// description of the feature and depend on the server version
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum S3Provider {
    /// Amazon S3
    Aws,
    /// Cloudflare R2
    R2,
    /// MinIO
    #[serde(rename = "minio")]
    MinIo,
    /// Anything else S3-compatible: no checksums by default and no conditional writes
    Other,
}

impl S3Provider {
    /// The provider an endpoint most likely is: AWS for the default endpoint or any
    /// `*.amazonaws.com` host, R2 for `*.r2.cloudflarestorage.com`, otherwise [`S3Provider::Other`]
    /// (MinIO cannot be told from its host, so it is only ever chosen explicitly)
    pub fn detect(endpoint: &S3Endpoint) -> Self {
        let Some(url) = &endpoint.endpoint_url else {
            return Self::Aws;
        };
        match url.host() {
            Some(Host::Domain(host)) if host.ends_with(".amazonaws.com") => Self::Aws,
            Some(Host::Domain(host)) if host.ends_with(".r2.cloudflarestorage.com") => Self::R2,
            _ => Self::Other,
        }
    }

    /// Whether `If-None-Match`/`If-Match` on `PutObject` and `CompleteMultipartUpload` are known
    /// to be honored; without that a conditional upload would silently overwrite
    pub fn conditional_writes(self) -> bool {
        matches!(self, Self::Aws | Self::R2 | Self::MinIo)
    }

    /// The single request limit
    pub fn max_request(self) -> u64 {
        Provider::from(self).max_request()
    }
}

impl Provider {
    /// The largest body one request may carry, as a `PutObject` or as one part
    pub fn max_request(self) -> u64 {
        match self {
            Self::R2 => MAX_SINGLE_PUT - 5 * MIB,
            Self::Aws | Self::MinIo | Self::Other | Self::Gcs => MAX_SINGLE_PUT,
        }
    }

    /// The largest object the provider stores
    pub fn max_object(self) -> u64 {
        match self {
            Self::Gcs => 5 * TIB,
            Self::R2 => 5 * TIB - 5 * GIB,
            Self::Aws | Self::MinIo | Self::Other => u64::from(MAX_PARTS) * MAX_PART_SIZE,
        }
    }
}
impl S3Provider {
    /// The checksum used when the configuration does not choose one
    pub fn default_checksum(self) -> ChecksumMode {
        match self {
            Self::Aws => ChecksumMode::Crc64Nvme,
            Self::R2 | Self::MinIo | Self::Other => ChecksumMode::None,
        }
    }
}

impl FromStr for S3Provider {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        Ok(match text {
            "aws" => Self::Aws,
            "r2" => Self::R2,
            "minio" => Self::MinIo,
            "other" => Self::Other,
            other => bail!("unknown provider {other:?}; expected aws, r2, minio or other"),
        })
    }
}

impl fmt::Display for S3Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Provider::from(*self).fmt(f)
    }
}

impl fmt::Display for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Aws => "aws",
            Self::R2 => "r2",
            Self::MinIo => "minio",
            Self::Other => "other",
            Self::Gcs => "gcs",
        })
    }
}

/// Which end-to-end checksum an upload sends
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChecksumMode {
    /// CRC-64/NVME per part and for the whole object (`FULL_OBJECT`), verified by the store
    Crc64Nvme,
    /// No checksum headers; integrity rests on TLS
    None,
}

impl FromStr for ChecksumMode {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        match text {
            "crc64nvme" => Ok(Self::Crc64Nvme),
            "none" => Ok(Self::None),
            other => bail!("unknown checksum {other:?}; expected crc64nvme or none"),
        }
    }
}

/// Whether request bodies are inside the SigV4 signature
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PayloadSigning {
    /// `UNSIGNED-PAYLOAD`: integrity rests on TLS and the checksum headers, with no extra hashing
    #[default]
    Unsigned,
    /// The SHA-256 of every body in the signature, for buckets whose policy refuses unsigned
    /// payloads; each part is hashed once, with its checksum, on the blocking pool
    Sha256,
}

/// What an upload may replace, sent as a condition on the request that creates the object
/// (`PutObject` or `CompleteMultipartUpload`; S3 ignores conditions anywhere else)
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Overwrite {
    /// Replace whatever is there
    Always,
    /// Only create: `If-None-Match: *`
    IfAbsent,
    /// Only replace this exact object: `If-Match: <etag>`
    IfMatch(ETag),
    /// Replace whatever is there unless it already holds the source's bytes, which then are not
    /// sent at all ([`crate::upload::UploadOutcome::Skipped`])
    ///
    /// Before any `PutObject` or `CreateMultipartUpload`, a `HeadObject` in checksum mode looks
    /// at the stored object. When it has the source's size, a full-object CRC-64/NVME and every
    /// user-metadata entry this upload would attach (digest metadata included), the source is
    /// read once, checksummed (and hashed for a BLAKE3 report in the same pass), and the upload
    /// is skipped if the CRCs match. A missing object (`404`, or `403` for a caller without
    /// `s3:ListBucket`), another size, no full-object CRC-64/NVME (a store that keeps none, or an
    /// object written without one), other metadata, or a failed `HEAD` uploads at once without
    /// reading the source first; a CRC that differs uploads after that one read. Entries the
    /// stored object has beyond this upload's metadata are not compared. With a
    /// [`crate::upload::ContentDigest::Metadata`] digest, the source is hashed before the
    /// `HEAD` (the metadata needs it whatever the `HEAD` finds), and that pass takes the CRC
    /// too, so the comparison reads nothing more, unless a whole-file
    /// [`crate::upload::WholeFileDigestMode::Report`] needs file-relative hashes it did not
    /// keep.
    ///
    /// The check is independent of [`ChecksumMode`]: with [`ChecksumMode::None`] the CRC is
    /// computed only for the comparison, and an upload then sends none, so a later check of the
    /// object it writes finds a CRC only if the store adds its own (S3 does). No condition is
    /// sent, so a write landing between the `HEAD` and the upload is replaced as with
    /// [`Overwrite::Always`], and a journaled multipart upload of either mode resumes under the
    /// other.
    ///
    /// CRC-64/NVME catches accidental differences and partial writes; it is not a cryptographic
    /// hash, so it does not protect against someone with write access to the bucket who stores
    /// different bytes with the same CRC on purpose.
    ///
    /// Only for whole objects known before they are sent ([`crate::upload::UploadJob`]): a
    /// stream or a growing file is refused when it is prepared
    IfChecksumDiffers,
}

impl Overwrite {
    /// The condition header, if any
    pub(crate) fn header(&self) -> Result<Option<(HeaderName, HeaderValue)>> {
        Ok(match self {
            Self::Always | Self::IfChecksumDiffers => None,
            Self::IfAbsent => Some((IF_NONE_MATCH, HeaderValue::from_static("*"))),
            Self::IfMatch(etag) => Some((
                IF_MATCH,
                HeaderValue::from_str(etag.as_str())
                    .map_err(|_| eyre!("ETag {etag} cannot be sent in If-Match"))?,
            )),
        })
    }

    /// Whether the upload carries a condition
    pub fn is_conditional(&self) -> bool {
        matches!(self, Self::IfAbsent | Self::IfMatch(_))
    }

    /// Whether the stored object is checked before the upload, which may then be skipped
    pub fn skips_matching(&self) -> bool {
        matches!(self, Self::IfChecksumDiffers)
    }
}

/// A part size S3 accepts: 5 MiB to 5 GiB
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartSize(NonZeroU64);

impl PartSize {
    /// The default: 64 MiB, so 4 GiB of buffers keep 64 parts in flight
    pub const DEFAULT: Self = Self(NonZeroU64::new(64 * MIB).expect("non-zero"));

    /// `bytes`, if it is within the provider limits
    pub fn new(bytes: u64) -> Result<Self> {
        if !(MIN_PART_SIZE..=MAX_PART_SIZE).contains(&bytes) {
            bail!(
                "part size {} is outside S3's limits of 5 MiB to 5 GiB",
                format_bytes(bytes)
            );
        }
        Ok(Self(NonZeroU64::new(bytes).expect("at least 5 MiB")))
    }

    /// The size in bytes
    pub fn get(self) -> u64 {
        self.0.get()
    }
}

impl Default for PartSize {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The largest object sent as one `PutObject` instead of a multipart upload, at most 5 GiB
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SinglePutMax(u64);

impl SinglePutMax {
    /// The default: 64 MiB, above which parallel parts win
    pub const DEFAULT: Self = Self(64 * MIB);

    /// `bytes`, if one `PutObject` can carry it
    pub fn new(bytes: u64) -> Result<Self> {
        if bytes > MAX_SINGLE_PUT {
            bail!(
                "single PUT limit {} is over S3's 5 GiB",
                format_bytes(bytes)
            );
        }
        Ok(Self(bytes))
    }

    /// The limit in bytes
    pub fn get(self) -> u64 {
        self.0
    }
}

impl Default for SinglePutMax {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The memory an [`crate::upload::Uploader`] may hold in part buffers and the part size it aims
/// for; at least one part must fit, or no upload could ever start
///
/// Request concurrency is not part of the budget: the [`crate::Transport`] owns the connection
/// count, and an upload's send streams are `min(connections, memory / part size)`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadBudget {
    memory: u64,
    part_size: PartSize,
}

impl UploadBudget {
    /// The default: 4 GiB of 64 MiB parts
    pub const DEFAULT: Self = Self {
        memory: 4 * GIB,
        part_size: PartSize::DEFAULT,
    };

    /// A budget of `memory` bytes for parts of `part_size`; refuses memory that cannot hold one
    /// part
    pub fn new(memory: u64, part_size: PartSize) -> Result<Self> {
        if memory < part_size.get() {
            bail!(
                "a memory budget of {} cannot hold one {} part; raise the memory or lower the part size",
                format_bytes(memory),
                format_bytes(part_size.get())
            );
        }
        Ok(Self { memory, part_size })
    }

    /// The memory in bytes
    pub fn memory(self) -> u64 {
        self.memory
    }

    /// The part size aimed for (a huge object may need larger parts to stay within 10,000)
    pub fn part_size(self) -> PartSize {
        self.part_size
    }
}

impl Default for UploadBudget {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// How a multipart object splits: uniform parts with a shorter last one, as R2 requires, and at
/// most 10,000 of them
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct PartPlan {
    len: u64,
    part_size: u64,
    count: u16,
}

impl PartPlan {
    /// Splits `len` bytes into parts of `part_size`, grown (to a whole MiB) when 10,000 parts
    /// would not cover the object; refuses an empty object, one larger than `provider` stores,
    /// and parts larger than one `provider` request
    pub fn new(len: u64, part_size: PartSize, provider: Provider) -> Result<Self> {
        Self::check_object(len, provider)?;
        let needed = len.div_ceil(u64::from(MAX_PARTS)).div_ceil(MIB) * MIB;
        Self::with_part_size(len, part_size.get().max(needed), provider)
    }

    /// Like [`PartPlan::new`], but with a power-of-two part size: `part_size` rounded up to one,
    /// then doubled until 10,000 parts cover the object. Every part is then one subtree of the
    /// object's BLAKE3 tree, which [`crate::upload::ContentDigest::Report`] needs
    pub fn power_of_two(len: u64, part_size: PartSize, provider: Provider) -> Result<Self> {
        Self::check_object(len, provider)?;
        let mut size = part_size.get().next_power_of_two();
        while len.div_ceil(size) > u64::from(MAX_PARTS) {
            size *= 2;
        }
        Self::with_part_size(len, size, provider)
            .wrap_err("a BLAKE3 report needs power-of-two parts")
    }

    /// Splits `len` bytes into parts of exactly `part_size`, checking provider and part-count
    /// limits (used when a whole-file BLAKE3 group pins every split range to one power-of-two
    /// part size)
    pub(crate) fn with_exact_part_size(
        len: u64,
        part_size: u64,
        provider: Provider,
    ) -> Result<Self> {
        Self::check_object(len, provider)?;
        if part_size < MIN_PART_SIZE {
            bail!(
                "part size {} is below S3's 5 MiB minimum",
                format_bytes(part_size)
            );
        }
        if len.div_ceil(part_size) > u64::from(MAX_PARTS) {
            bail!(
                "{} in {} parts exceeds S3's {MAX_PARTS}-part limit",
                format_bytes(len),
                format_bytes(part_size)
            );
        }
        Self::with_part_size(len, part_size, provider)
    }

    fn check_object(len: u64, provider: Provider) -> Result<()> {
        if len == 0 {
            bail!("an empty object is sent with one PutObject, not as a multipart upload");
        }
        if len > provider.max_object() {
            bail!(
                "{} is larger than the {} objects {provider} stores",
                format_bytes(len),
                format_bytes(provider.max_object())
            );
        }
        Ok(())
    }

    fn with_part_size(len: u64, part_size: u64, provider: Provider) -> Result<Self> {
        if part_size > provider.max_request() {
            bail!(
                "{} needs {} parts, larger than the {} one {provider} request takes",
                format_bytes(len),
                format_bytes(part_size),
                format_bytes(provider.max_request())
            );
        }
        let count = u16::try_from(len.div_ceil(part_size)).expect("at most 10,000 parts");
        Ok(Self {
            len,
            part_size,
            count,
        })
    }

    /// The object length
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Always false: a plan covers at least one byte
    pub fn is_empty(&self) -> bool {
        false
    }

    /// The size of every part but the last
    pub fn part_size(&self) -> u64 {
        self.part_size
    }

    /// The number of parts
    pub fn count(&self) -> u16 {
        self.count
    }

    /// Every part number, in order
    pub fn numbers(&self) -> impl Iterator<Item = PartNumber> + use<> {
        (1..=self.count).map(|number| PartNumber::new(number).expect("at most 10,000 parts"))
    }

    /// The `(offset, len)` within the object of part `number`
    pub fn range(&self, number: PartNumber) -> (u64, u64) {
        let offset = u64::from(number.get() - 1) * self.part_size;
        (offset, self.part_size.min(self.len - offset))
    }
}

/// `n` bytes in binary units, for messages
pub(crate) fn format_bytes(n: u64) -> String {
    match n {
        n if n >= GIB && n % GIB == 0 => format!("{} GiB", n / GIB),
        n if n >= MIB && n % MIB == 0 => format!("{} MiB", n / MIB),
        n => format!("{n} bytes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_stay_within_ten_thousand_parts() {
        assert_eq!(Provider::Gcs.max_object(), 5 * TIB);
        assert_eq!(Provider::Gcs.max_request(), 5 * GIB);
        assert!(PartPlan::new(5 * TIB + 1, PartSize::DEFAULT, Provider::Gcs).is_err());
        assert!("gcs".parse::<S3Provider>().is_err());
        let plan = PartPlan::new(64 * MIB * 3 + 7, PartSize::DEFAULT, Provider::Aws).unwrap();
        assert_eq!((plan.count(), plan.part_size()), (4, 64 * MIB));
        assert_eq!(plan.range(PartNumber::new(4).unwrap()), (3 * 64 * MIB, 7));
        // one byte over 10,000 minimum parts grows the part size to the next whole MiB
        let plan = PartPlan::new(
            10_000 * MIN_PART_SIZE + 1,
            PartSize::new(MIN_PART_SIZE).unwrap(),
            Provider::Aws,
        )
        .unwrap();
        assert_eq!(plan.part_size(), 6 * MIB);
        assert_eq!(plan.count(), 8334);
        assert!(
            PartPlan::new(10_000 * MAX_PART_SIZE + 1, PartSize::DEFAULT, Provider::Aws).is_err()
        );
        assert!(PartPlan::new(0, PartSize::DEFAULT, Provider::Aws).is_err());
        // R2 stores at most 5 TiB less 5 GiB, in requests of at most 5 GiB less 5 MiB
        let r2_max = 5 * TIB - 5 * GIB;
        let plan = PartPlan::new(r2_max, PartSize::DEFAULT, Provider::R2).unwrap();
        assert!(plan.part_size() <= Provider::R2.max_request());
        assert!(PartPlan::new(r2_max + 1, PartSize::DEFAULT, Provider::R2).is_err());
        assert!(
            PartPlan::new(6 * GIB, PartSize::new(MAX_PART_SIZE).unwrap(), Provider::R2).is_err()
        );
        assert!(
            PartPlan::new(
                6 * GIB,
                PartSize::new(MAX_PART_SIZE).unwrap(),
                Provider::Aws
            )
            .is_ok()
        );
    }

    #[test]
    fn power_of_two_plans_round_up_and_double() {
        let plan =
            PartPlan::power_of_two(20 * MIB + 1, PartSize::new(5 * MIB).unwrap(), Provider::Aws)
                .unwrap();
        assert_eq!((plan.part_size(), plan.count()), (8 * MIB, 3));
        let plan = PartPlan::power_of_two(
            10_000 * 8 * MIB + 1,
            PartSize::new(5 * MIB).unwrap(),
            Provider::Aws,
        )
        .unwrap();
        assert_eq!((plan.part_size(), plan.count()), (16 * MIB, 5_001));
        let plan = PartPlan::power_of_two(10_000 * 64 * MIB + 1, PartSize::DEFAULT, Provider::Aws)
            .unwrap();
        assert_eq!(plan.part_size(), 128 * MIB);
        // 5 GiB parts are not a power of two, so the largest is 4 GiB: 10,000 of them
        assert!(
            PartPlan::power_of_two(10_000 * 4 * GIB + 1, PartSize::DEFAULT, Provider::Aws).is_err()
        );
        assert!(PartPlan::power_of_two(0, PartSize::DEFAULT, Provider::Aws).is_err());
    }

    #[test]
    fn sizes_parse_against_provider_limits() {
        assert!(PartSize::new(5 * MIB - 1).is_err());
        assert!(PartSize::new(5 * GIB + 1).is_err());
        assert!(UploadBudget::new(16 * MIB, PartSize::new(32 * MIB).unwrap()).is_err());
        assert!(SinglePutMax::new(5 * GIB + 1).is_err());
        let r2 = S3Endpoint::new(
            Some("https://acct.r2.cloudflarestorage.com"),
            "auto",
            crate::source::Addressing::Auto,
        )
        .unwrap();
        assert_eq!(S3Provider::detect(&r2), S3Provider::R2);
        assert_eq!(S3Provider::detect(&S3Endpoint::default()), S3Provider::Aws);
        assert_eq!(S3Provider::R2.default_checksum(), ChecksumMode::None);
    }
}
