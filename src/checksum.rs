//! CRC-64/NVME for S3 uploads and CRC32C for Cloud Storage reads
//!
//! S3 takes it as `x-amz-checksum-crc64nvme`: the 8 checksum bytes, big-endian, in standard
//! base64. A multipart upload's `FULL_OBJECT` checksum is the CRC of the whole object, which
//! [`Crc64Nvme::combine`] builds from the ordered part CRCs without reading the bytes again

use std::fmt;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use crc_fast::{CrcAlgorithm, checksum_combine, crc32_iscsi, crc64_nvme};
use eyre::{Result, bail, eyre};
use http::HeaderMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A Castagnoli CRC in the Cloud Storage wire format
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Crc32c(u32);

impl Crc32c {
    /// Computes the checksum of the stored bytes
    pub fn of(data: &[u8]) -> Self {
        Self(crc32_iscsi(data))
    }

    /// Wraps the raw checksum
    pub const fn from_u32(value: u32) -> Self {
        Self(value)
    }

    /// The raw checksum
    pub const fn value(self) -> u32 {
        self.0
    }

    /// Appends the checksum of the next span in byte order
    pub fn combine(self, next: Self, next_len: u64) -> Self {
        let combined = checksum_combine(
            CrcAlgorithm::Crc32Iscsi,
            self.0.into(),
            next.0.into(),
            next_len,
        );
        Self(u32::try_from(combined).expect("CRC32C fits in 32 bits"))
    }

    /// Standard base64 of the four big-endian bytes
    pub fn to_base64(self) -> String {
        STANDARD.encode(self.0.to_be_bytes())
    }

    /// Parses a JSON or XML checksum
    pub fn from_base64(text: &str) -> Result<Self> {
        let bytes = STANDARD
            .decode(text)
            .map_err(|_| eyre!("invalid CRC32C base64"))?;
        Ok(Self(u32::from_be_bytes(
            bytes
                .try_into()
                .map_err(|_| eyre!("CRC32C requires four bytes"))?,
        )))
    }

    /// Reads all hash fields and rejects conflicting or incomplete CRC32C evidence
    pub fn from_headers(headers: &HeaderMap) -> Result<Option<Self>> {
        let mut found = None;
        for raw in headers.get_all("x-goog-hash") {
            for field in raw.to_str()?.split(',') {
                let (name, value) = field.split_once('=').unwrap_or((field, ""));
                if name.trim().eq_ignore_ascii_case("crc32c") {
                    let crc = Self::from_base64(value.trim())?;
                    if found.replace(crc).is_some_and(|old| old != crc) {
                        bail!("conflicting CRC32C headers");
                    }
                } else if name
                    .split_whitespace()
                    .next()
                    .is_some_and(|s| s.eq_ignore_ascii_case("crc32c"))
                {
                    bail!("malformed CRC32C header");
                }
            }
        }
        Ok(found)
    }
}

impl FromStr for Crc32c {
    type Err = eyre::Report;
    fn from_str(text: &str) -> Result<Self> {
        Self::from_base64(text)
    }
}

impl TryFrom<String> for Crc32c {
    type Error = eyre::Report;
    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

impl From<Crc32c> for String {
    fn from(value: Crc32c) -> Self {
        value.to_base64()
    }
}

impl fmt::Display for Crc32c {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_base64())
    }
}

/// The header carrying a CRC-64/NVME on `PutObject`, `UploadPart`, `CompleteMultipartUpload`
/// and checksum-mode `HeadObject`
pub const CRC64NVME_HEADER: &str = "x-amz-checksum-crc64nvme";

/// A CRC-64/NVME checksum (poly `0xad93d23594c93659`, reflected, init and xorout all ones)
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Crc64Nvme(u64);

impl Crc64Nvme {
    /// The checksum of `data`, computed with the fastest SIMD path the CPU has
    pub fn of(data: &[u8]) -> Self {
        Self(crc64_nvme(data))
    }

    /// Wraps a raw checksum value
    pub const fn from_u64(value: u64) -> Self {
        Self(value)
    }

    /// The raw checksum value
    pub const fn value(self) -> u64 {
        self.0
    }

    /// The checksum of `a ++ b` from the checksum of `a` (`self`), the checksum of `b` and the
    /// length of `b`, so a whole object's checksum comes from its ordered part checksums
    pub fn combine(self, next: Self, next_len: u64) -> Self {
        Self(checksum_combine(
            CrcAlgorithm::Crc64Nvme,
            self.0,
            next.0,
            next_len,
        ))
    }

    /// The header form: standard base64 of the big-endian bytes
    pub fn to_base64(self) -> String {
        STANDARD.encode(self.0.to_be_bytes())
    }

    /// Parses the header form, which must decode to exactly 8 bytes
    pub fn from_base64(text: &str) -> Result<Self> {
        let bytes = STANDARD
            .decode(text.trim())
            .map_err(|err| eyre!("CRC64NVME {text:?} is not base64: {err}"))?;
        let Ok(bytes) = <[u8; 8]>::try_from(bytes.as_slice()) else {
            bail!(
                "CRC64NVME {text:?} decodes to {} bytes, expected 8",
                bytes.len()
            );
        };
        Ok(Self(u64::from_be_bytes(bytes)))
    }
}

impl FromStr for Crc64Nvme {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        Self::from_base64(text)
    }
}

impl fmt::Display for Crc64Nvme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_base64())
    }
}

impl Serialize for Crc64Nvme {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Crc64Nvme {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl fmt::Debug for Crc64Nvme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Crc64Nvme({:#018x})", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn castagnoli_vectors_and_spans() {
        let crc = Crc32c::of(b"123456789");
        assert_eq!(crc.value(), 0xe3069283);
        assert_eq!(crc.to_base64(), "4waSgw==");
        assert_eq!(Crc32c::of(b"").value(), 0);
        let bytes = pseudo_random(10003);
        for split in [0, 1, 3, 512, 9999, bytes.len()] {
            let (left, right) = bytes.split_at(split);
            assert_eq!(
                Crc32c::of(left).combine(Crc32c::of(right), right.len() as u64),
                Crc32c::of(&bytes)
            );
        }
        let mut suffix = Crc32c::of(b"x");
        for i in 0..31 {
            suffix = suffix.combine(suffix, 1 << i);
        }
        let tail = suffix.combine(suffix, 1 << 31).combine(crc, 9);
        assert_eq!(
            crc.combine(tail, (1 << 32) + 9),
            crc.combine(suffix, 1 << 31)
                .combine(suffix, 1 << 31)
                .combine(crc, 9)
        );
    }

    #[test]
    fn hash_headers_must_agree() {
        let mut headers = HeaderMap::new();
        headers.append("x-goog-hash", "md5=AAAA".parse().unwrap());
        assert_eq!(Crc32c::from_headers(&headers).unwrap(), None);
        for field in ["md5=abc==, crc32c = 4waSgw== ", "crc32c=4waSgw=="] {
            headers.append("x-goog-hash", field.parse().unwrap());
        }
        assert_eq!(
            Crc32c::from_headers(&headers).unwrap(),
            Some(Crc32c::of(b"123456789"))
        );
        for field in [
            "crc32c",
            "crc32c=",
            "crc32c=**",
            "crc32c=AAAA",
            "crc32c=AAAAAA==",
            "CRC32C extra=4waSgw==",
        ] {
            let mut bad = headers.clone();
            bad.append("x-goog-hash", field.parse().unwrap());
            assert!(Crc32c::from_headers(&bad).is_err(), "{field}");
        }
    }

    /// Bit-at-a-time CRC-64/NVME straight from the catalogue parameters (reflected poly
    /// `0x9a6c9329ac4bc9b5` = `0xad93d23594c93659` bit-reversed), sharing nothing with crc-fast
    fn bitwise(data: &[u8]) -> u64 {
        let mut crc = u64::MAX;
        for &byte in data {
            crc ^= u64::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0x9a6c_9329_ac4b_c9b5
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    fn pseudo_random(len: usize) -> Vec<u8> {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 32) as u8
            })
            .collect()
    }

    #[test]
    fn matches_the_catalogue_check_value() {
        // reveng's CRC catalogue: CRC-64/NVME check = 0xae8b14860a799888 over "123456789"
        assert_eq!(bitwise(b"123456789"), 0xae8b_1486_0a79_9888);
        assert_eq!(Crc64Nvme::of(b"123456789").value(), 0xae8b_1486_0a79_9888);
        assert_eq!(Crc64Nvme::of(b"").value(), bitwise(b""));
        assert_eq!(Crc64Nvme::of(b"").value(), 0);
    }

    #[test]
    fn simd_path_matches_the_bitwise_reference_across_lengths() {
        let data = pseudo_random(70_000);
        // lengths around the SIMD block and fold sizes, plus odd tails
        for len in [
            1, 7, 15, 16, 17, 63, 64, 65, 255, 256, 257, 4095, 4096, 65_537, 70_000,
        ] {
            assert_eq!(
                Crc64Nvme::of(&data[..len]).value(),
                bitwise(&data[..len]),
                "len {len}"
            );
        }
    }

    #[test]
    fn combined_parts_equal_the_whole_buffer_with_an_uneven_last_part() {
        let data = pseudo_random(5 * 4096 + 1234);
        let whole = bitwise(&data);
        for part_size in [4096, 5000, 1, data.len()] {
            let mut parts = data.chunks(part_size);
            let first = Crc64Nvme::of(parts.next().unwrap());
            let combined = parts.fold(first, |acc, part| {
                acc.combine(Crc64Nvme::of(part), part.len() as u64)
            });
            assert_eq!(combined.value(), whole, "part size {part_size}");
        }
        // an empty trailing part changes nothing
        let crc = Crc64Nvme::of(&data);
        assert_eq!(crc.combine(Crc64Nvme::of(b""), 0), crc);
    }

    #[test]
    fn header_form_is_big_endian_base64() {
        let crc = Crc64Nvme::from_u64(0xae8b_1486_0a79_9888);
        // base64 of the bytes ae 8b 14 86 0a 79 98 88
        assert_eq!(crc.to_base64(), "rosUhgp5mIg=");
        assert_eq!("rosUhgp5mIg=".parse::<Crc64Nvme>().unwrap(), crc);
        assert!(Crc64Nvme::from_base64("rosUhgp5mA==").is_err());
        assert!(Crc64Nvme::from_base64("not base64!").is_err());
    }
}
