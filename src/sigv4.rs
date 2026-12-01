//! Pure-Rust AWS Signature Version 4 (`ring::hmac` + `sha2`) and credential loading
//!
//! Requests are signed in the `Authorization` header. [`S3Signer::sign_request`] signs `host`,
//! every `x-amz-*` header the request carries (user metadata, checksums, checksum type) and the
//! `If-Match`/`If-None-Match` preconditions, so none of them can be altered or dropped without
//! breaking the signature. The payload is either `UNSIGNED-PAYLOAD` (TLS and S3 checksums cover
//! integrity) or its SHA-256, for buckets whose policy demands a signed payload

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use eyre::{Result, WrapErr, bail, eyre};
use http::HeaderMap;
use http::header::{AUTHORIZATION, HeaderValue, IF_MATCH, IF_NONE_MATCH};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use ring::hmac;
use sha2::{Digest, Sha256};
use url::Url;

use crate::types::Sha256Hex;

/// The `x-amz-content-sha256` value for a payload that is not hashed
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

/// What `x-amz-content-sha256` declares about the body, and what the signature covers
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadHash {
    /// `UNSIGNED-PAYLOAD`: the body is outside the signature
    Unsigned,
    /// The SHA-256 of the exact body bytes, which the server recomputes and checks
    Sha256(Sha256Hex),
}

impl PayloadHash {
    /// The `x-amz-content-sha256` header value
    pub fn header_value(&self) -> String {
        match self {
            Self::Unsigned => UNSIGNED_PAYLOAD.to_string(),
            Self::Sha256(digest) => digest.to_string(),
        }
    }
}

/// Characters SigV4 leaves unencoded: `A-Z a-z 0-9 - _ . ~`
pub const SIGV4_QUERY_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// The SigV4 set for S3 object paths, which also keeps `/`
pub const SIGV4_PATH_SET: &AsciiSet = &SIGV4_QUERY_SET.remove(b'/');

/// A secret string whose `Debug` never prints it
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wraps a secret value
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The secret value, for signing only
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// AWS access key credentials
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwsCredentials {
    /// The access key ID (not secret, but kept out of logs anyway)
    pub access_key_id: String,
    /// The secret access key
    pub secret_access_key: Secret,
    /// The session token of temporary credentials
    pub session_token: Option<Secret>,
}

/// Where credentials came from, for the CLI to report
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CredentialOrigin {
    /// `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
    Environment,
    /// A profile of the shared credentials file
    SharedFile {
        /// The file read
        path: PathBuf,
        /// The profile used
        profile: String,
    },
}

/// Loads credentials the way the AWS CLI does for static keys: the environment first, then the
/// shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, else `~/.aws/credentials`) under
/// `profile` (else `AWS_PROFILE`, else `default`)
///
/// Returns `Ok(None)` when no credentials exist, so the caller can fall back to unsigned
/// requests; a profile that was named explicitly but is missing is an error
pub fn load_credentials(
    env: &dyn Fn(&str) -> Option<String>,
    profile: Option<&str>,
) -> Result<Option<(AwsCredentials, CredentialOrigin)>> {
    let non_empty = |name: &str| env(name).filter(|value| !value.is_empty());
    if let (Some(id), Some(secret)) = (
        non_empty("AWS_ACCESS_KEY_ID"),
        non_empty("AWS_SECRET_ACCESS_KEY"),
    ) {
        let credentials = AwsCredentials {
            access_key_id: id,
            secret_access_key: Secret::new(secret),
            session_token: non_empty("AWS_SESSION_TOKEN").map(Secret::new),
        };
        return Ok(Some((credentials, CredentialOrigin::Environment)));
    }

    let explicit_profile = profile
        .map(str::to_string)
        .or_else(|| non_empty("AWS_PROFILE"));
    let profile_name = explicit_profile
        .clone()
        .unwrap_or_else(|| "default".to_string());
    let path = match non_empty("AWS_SHARED_CREDENTIALS_FILE") {
        Some(path) => PathBuf::from(path),
        None => match non_empty("HOME") {
            Some(home) => PathBuf::from(home).join(".aws").join("credentials"),
            None => return Ok(None),
        },
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if explicit_profile.is_some() {
                bail!(
                    "AWS profile {profile_name:?} requested but {} does not exist",
                    path.display()
                );
            }
            return Ok(None);
        }
        Err(err) => return Err(err).wrap_err_with(|| format!("reading {}", path.display())),
    };
    match parse_shared_credentials(&text, &profile_name)? {
        Some(credentials) => Ok(Some((
            credentials,
            CredentialOrigin::SharedFile {
                path,
                profile: profile_name,
            },
        ))),
        None if explicit_profile.is_some() => {
            bail!(
                "AWS profile {profile_name:?} has no static keys in {}",
                path.display()
            )
        }
        None => Ok(None),
    }
}

/// Reads one profile's static keys from an INI-style shared credentials file
pub fn parse_shared_credentials(text: &str, profile: &str) -> Result<Option<AwsCredentials>> {
    let mut in_profile = false;
    let mut values = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(section) = line
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        {
            in_profile = section.trim() == profile;
            continue;
        }
        if in_profile && let Some((key, value)) = line.split_once('=') {
            values.insert(key.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    match (
        values.remove("aws_access_key_id"),
        values.remove("aws_secret_access_key"),
    ) {
        (Some(id), Some(secret)) if !id.is_empty() && !secret.is_empty() => {
            Ok(Some(AwsCredentials {
                access_key_id: id,
                secret_access_key: Secret::new(secret),
                session_token: values
                    .remove("aws_session_token")
                    .filter(|token| !token.is_empty())
                    .map(Secret::new),
            }))
        }
        (Some(_), None) | (None, Some(_)) => Err(eyre!(
            "profile {profile:?} has only one of aws_access_key_id and aws_secret_access_key"
        )),
        _ => Ok(None),
    }
}

/// A UTC timestamp in SigV4's two forms
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AmzDate {
    /// `YYYYMMDDTHHMMSSZ`
    pub date_time: String,
    /// `YYYYMMDD`
    pub date: String,
}

impl AmzDate {
    /// The timestamp for `time`
    pub fn from_system_time(time: SystemTime) -> Self {
        let secs = time
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs());
        let (year, month, day) = civil_from_days((secs / 86_400) as i64);
        let rem = secs % 86_400;
        let date = format!("{year:04}{month:02}{day:02}");
        let date_time = format!(
            "{date}T{:02}{:02}{:02}Z",
            rem / 3600,
            rem % 3600 / 60,
            rem % 60
        );
        Self { date_time, date }
    }

    /// The current time
    pub fn now() -> Self {
        Self::from_system_time(SystemTime::now())
    }
}

/// Days since 1970-01-01 to a proleptic Gregorian `(year, month, day)` (Howard Hinnant)
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// A proleptic Gregorian date to days since 1970-01-01 (Howard Hinnant)
pub(crate) fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let month = i64::from(month);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// A request reduced to what SigV4 hashes
#[derive(Clone, Debug)]
pub struct CanonicalRequest {
    /// `GET`, `HEAD`, ...
    pub method: String,
    /// The URI-encoded path, as sent
    pub path: String,
    /// The canonical (sorted, re-encoded) query string
    pub query: String,
    /// Lowercase header names to trimmed values; every one is signed
    pub headers: BTreeMap<String, String>,
    /// The hex SHA-256 of the payload, or [`UNSIGNED_PAYLOAD`]
    pub payload_hash: String,
}

impl CanonicalRequest {
    /// The `;`-joined signed header names
    pub fn signed_headers(&self) -> String {
        self.headers
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(";")
    }

    /// The canonical request text
    pub fn text(&self) -> String {
        let headers: String = self
            .headers
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect();
        format!(
            "{}\n{}\n{}\n{headers}\n{}\n{}",
            self.method,
            self.path,
            self.query,
            self.signed_headers(),
            self.payload_hash
        )
    }
}

/// Canonicalizes a raw query string: decodes each name and value, re-encodes it with the SigV4
/// set and sorts by name then value
pub fn canonical_query(raw: Option<&str>) -> String {
    let mut pairs: Vec<(String, String)> = raw
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (sigv4_encode_component(name), sigv4_encode_component(value))
        })
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn sigv4_encode_component(raw: &str) -> String {
    let decoded = percent_decode_str(raw).collect::<Vec<u8>>();
    percent_encoding::percent_encode(&decoded, SIGV4_QUERY_SET).to_string()
}

/// URI-encodes an S3 key for a request path, keeping `/`
pub fn encode_path(key: &str) -> String {
    utf8_percent_encode(key, SIGV4_PATH_SET).to_string()
}

/// URI-encodes a query component with the SigV4 set
pub fn encode_query_component(value: &str) -> String {
    utf8_percent_encode(value, SIGV4_QUERY_SET).to_string()
}

fn hmac_sha256(key: &[u8], data: &str) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data.as_bytes())
}

/// The credential scope `date/region/service/aws4_request`
pub fn credential_scope(date: &str, region: &str, service: &str) -> String {
    format!("{date}/{region}/{service}/aws4_request")
}

/// The `Authorization` header value for a canonical request
pub fn authorization(
    request: &CanonicalRequest,
    credentials: &AwsCredentials,
    region: &str,
    service: &str,
    time: &AmzDate,
) -> String {
    let scope = credential_scope(&time.date, region, service);
    let hashed = hex::encode(Sha256::digest(request.text().as_bytes()));
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{}\n{scope}\n{hashed}", time.date_time);
    let secret = format!("AWS4{}", credentials.secret_access_key.expose());
    let k_date = hmac_sha256(secret.as_bytes(), &time.date);
    let k_region = hmac_sha256(k_date.as_ref(), region);
    let k_service = hmac_sha256(k_region.as_ref(), service);
    let k_signing = hmac_sha256(k_service.as_ref(), "aws4_request");
    let signature = hex::encode(hmac_sha256(k_signing.as_ref(), &string_to_sign));
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={}, Signature={signature}",
        credentials.access_key_id,
        request.signed_headers()
    )
}

/// The `Host` header value SigV4 signs: the host plus a non-default port
pub fn host_header(url: &Url) -> Result<String> {
    let host = url.host_str().ok_or_else(|| eyre!("URL has no host"))?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    })
}

/// Signs bodiless S3 requests with fixed credentials and region
#[derive(Clone, Debug)]
pub struct S3Signer {
    credentials: AwsCredentials,
    region: String,
}

impl S3Signer {
    /// A signer for service `s3` in `region`
    pub fn new(credentials: AwsCredentials, region: impl Into<String>) -> Self {
        Self {
            credentials,
            region: region.into(),
        }
    }

    /// Signs `method url` at `time`: sets `x-amz-date`, `x-amz-content-sha256` (from `payload`)
    /// and the session token, then adds `Authorization` over `host`, every `x-amz-*` header in
    /// `headers` and `If-Match`/`If-None-Match` when present
    ///
    /// Header values are canonicalized as SigV4 asks (trimmed, inner runs of spaces collapsed,
    /// repeated headers joined with `,`); a value that is not visible ASCII is refused rather than
    /// signed in a form the server would read differently
    pub fn sign_request(
        &self,
        method: &str,
        url: &Url,
        headers: &mut HeaderMap,
        payload: PayloadHash,
        time: &AmzDate,
    ) -> Result<()> {
        let mut set = |name: &'static str, value: &str| -> Result<()> {
            headers.insert(name, HeaderValue::from_str(value)?);
            Ok(())
        };
        set("x-amz-content-sha256", &payload.header_value())?;
        set("x-amz-date", &time.date_time)?;
        match &self.credentials.session_token {
            Some(token) => set("x-amz-security-token", token.expose())?,
            None => {
                headers.remove("x-amz-security-token");
            }
        }

        let mut signed = BTreeMap::new();
        signed.insert("host".to_string(), host_header(url)?);
        for name in headers.keys() {
            let lower = name.as_str();
            if !(lower.starts_with("x-amz-") || *name == IF_MATCH || *name == IF_NONE_MATCH) {
                continue;
            }
            let values = headers
                .get_all(name)
                .iter()
                .map(|value| {
                    value
                        .to_str()
                        .map(canonical_header_value)
                        .map_err(|_| eyre!("header {lower} has a value that is not visible ASCII"))
                })
                .collect::<Result<Vec<_>>>()?;
            signed.insert(lower.to_string(), values.join(","));
        }
        let request = CanonicalRequest {
            method: method.to_string(),
            path: if url.path().is_empty() {
                "/".to_string()
            } else {
                url.path().to_string()
            },
            query: canonical_query(url.query()),
            headers: signed,
            payload_hash: payload.header_value(),
        };
        let auth = authorization(&request, &self.credentials, &self.region, "s3", time);
        let mut auth = HeaderValue::from_str(&auth)?;
        auth.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth);
        Ok(())
    }
}

/// SigV4's `Trimall`: strips surrounding whitespace and collapses each inner run of spaces to one
pub fn canonical_header_value(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn creds(id: &str, secret: &str) -> AwsCredentials {
        AwsCredentials {
            access_key_id: id.into(),
            secret_access_key: Secret::new(secret),
            session_token: None,
        }
    }

    // aws-sig-v4-test-suite `get-vanilla`
    #[test]
    fn matches_aws_test_suite_get_vanilla() {
        let request = CanonicalRequest {
            method: "GET".into(),
            path: "/".into(),
            query: String::new(),
            headers: BTreeMap::from([
                ("host".to_string(), "example.amazonaws.com".to_string()),
                ("x-amz-date".to_string(), "20150830T123600Z".to_string()),
            ]),
            payload_hash: hex::encode(Sha256::digest(b"")),
        };
        let time = AmzDate {
            date_time: "20150830T123600Z".into(),
            date: "20150830".into(),
        };
        let auth = authorization(
            &request,
            &creds("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
            "us-east-1",
            "service",
            &time,
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
    }

    // the S3 SigV4 docs' "GET Object" example (Authenticating Requests: Using the Authorization Header)
    #[test]
    fn matches_s3_docs_get_object_example() {
        let request = CanonicalRequest {
            method: "GET".into(),
            path: "/test.txt".into(),
            query: String::new(),
            headers: BTreeMap::from([
                (
                    "host".to_string(),
                    "examplebucket.s3.amazonaws.com".to_string(),
                ),
                ("range".to_string(), "bytes=0-9".to_string()),
                (
                    "x-amz-content-sha256".to_string(),
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
                ),
                ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
            ]),
            payload_hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
        };
        let time = AmzDate {
            date_time: "20130524T000000Z".into(),
            date: "20130524".into(),
        };
        let auth = authorization(
            &request,
            &creds(
                "AKIAIOSFODNN7EXAMPLE",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            ),
            "us-east-1",
            "s3",
            &time,
        );
        assert!(
            auth.ends_with(
                "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
            ),
            "{auth}"
        );
    }

    // the S3 SigV4 docs' "GET Bucket (List Objects)" example
    #[test]
    fn matches_s3_docs_list_objects_example() {
        let request = CanonicalRequest {
            method: "GET".into(),
            path: "/".into(),
            query: canonical_query(Some("prefix=J&max-keys=2")),
            headers: BTreeMap::from([
                (
                    "host".to_string(),
                    "examplebucket.s3.amazonaws.com".to_string(),
                ),
                (
                    "x-amz-content-sha256".to_string(),
                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
                ),
                ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
            ]),
            payload_hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
        };
        assert_eq!(request.query, "max-keys=2&prefix=J");
        let time = AmzDate {
            date_time: "20130524T000000Z".into(),
            date: "20130524".into(),
        };
        let auth = authorization(
            &request,
            &creds(
                "AKIAIOSFODNN7EXAMPLE",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            ),
            "us-east-1",
            "s3",
            &time,
        );
        assert!(
            auth.ends_with(
                "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
            ),
            "{auth}"
        );
    }

    #[test]
    fn amz_date_and_civil_days_round_trip() {
        let time = UNIX_EPOCH + std::time::Duration::from_secs(1_440_938_160);
        let date = AmzDate::from_system_time(time);
        assert_eq!(date.date_time, "20150830T123600Z");
        assert_eq!(date.date, "20150830");
        for days in [-1_000_000, -1, 0, 59, 60, 11_016, 20_000, 2_932_896] {
            let (year, month, day) = civil_from_days(days);
            assert_eq!(days_from_civil(year, month, day), days);
        }
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
    }

    #[test]
    fn s3_signer_signs_unsigned_payload_with_session_token() {
        let mut credentials = creds("AKID", "SECRETKEY");
        credentials.session_token = Some(Secret::new("TOKEN"));
        let signer = S3Signer::new(credentials, "auto");
        let url =
            Url::parse("https://acct.r2.cloudflarestorage.com:8443/bucket/a%20b.bin").unwrap();
        let mut headers = HeaderMap::new();
        // neither a plain header nor a range is signed
        headers.insert("range", HeaderValue::from_static("bytes=0-9"));
        headers.insert("content-type", HeaderValue::from_static("text/plain"));
        let time = AmzDate {
            date_time: "20250101T000000Z".into(),
            date: "20250101".into(),
        };
        signer
            .sign_request("GET", &url, &mut headers, PayloadHash::Unsigned, &time)
            .unwrap();
        assert_eq!(headers["x-amz-content-sha256"], UNSIGNED_PAYLOAD);
        assert_eq!(headers["x-amz-security-token"], "TOKEN");
        let auth = headers[AUTHORIZATION].to_str().unwrap();
        assert!(
            auth.starts_with("AWS4-HMAC-SHA256 Credential=AKID/20250101/auto/s3/aws4_request, ")
        );
        assert!(
            auth.contains(
                "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,"
            )
        );
        assert!(headers[AUTHORIZATION].is_sensitive());
    }

    /// A PUT with user metadata (one value with runs of spaces), a CRC64NVME checksum, a
    /// checksum type and `If-None-Match`; the expected values come from botocore's
    /// `S3SigV4Auth` and a separate stdlib implementation (`tests/fixtures/sigv4-put-vector.py`),
    /// not from this module
    #[test]
    fn sign_request_matches_botocore_put_vector() {
        let mut credentials = creds(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        credentials.session_token = Some(Secret::new("SESSIONTOKEN"));
        let signer = S3Signer::new(credentials, "us-east-1");
        let url = Url::parse(
            "https://examplebucket.s3.amazonaws.com/photos/a%20b.jpg?partNumber=3&uploadId=VXBsb2FkSUQ",
        )
        .unwrap();
        let time = AmzDate {
            date_time: "20130524T000000Z".into(),
            date: "20130524".into(),
        };
        let body = b"hello multipart part three\n";
        let signed_headers = "SignedHeaders=host;if-none-match;x-amz-checksum-crc64nvme;\
            x-amz-checksum-type;x-amz-content-sha256;x-amz-date;x-amz-meta-blake3;\
            x-amz-meta-note;x-amz-security-token";
        let cases = [
            (
                PayloadHash::Unsigned,
                "400581aa0397c6b1991dbd683f1902ac7a1e3a7b228f48a951892d63abcab6d6",
            ),
            (
                PayloadHash::Sha256(Sha256Hex::digest(body)),
                "053d6955d6608e56ba5c49dce43864c0aac5b8bbfac182e89bd1003886e655ef",
            ),
        ];
        for (payload, signature) in cases {
            let mut headers = HeaderMap::new();
            for (name, value) in [
                (
                    "x-amz-meta-blake3",
                    "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
                ),
                ("x-amz-meta-note", "  two   spaces  inside "),
                ("x-amz-checksum-crc64nvme", "rosUhgp5mIg="),
                ("x-amz-checksum-type", "FULL_OBJECT"),
                ("if-none-match", "*"),
            ] {
                headers.insert(name, HeaderValue::from_static(value));
            }
            signer
                .sign_request("PUT", &url, &mut headers, payload, &time)
                .unwrap();
            assert_eq!(
                headers[AUTHORIZATION].to_str().unwrap(),
                format!(
                    "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
                     {signed_headers}, Signature={signature}"
                ),
                "{payload:?}"
            );
            assert_eq!(headers["x-amz-content-sha256"], payload.header_value());
        }
    }

    #[test]
    fn sign_request_refuses_values_it_cannot_canonicalize() {
        let signer = S3Signer::new(creds("AKID", "SECRET"), "us-east-1");
        let url = Url::parse("https://b.s3.amazonaws.com/k").unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-amz-meta-name",
            HeaderValue::from_bytes("caf\u{e9}".as_bytes()).unwrap(),
        );
        let time = AmzDate::from_system_time(UNIX_EPOCH);
        let err = signer
            .sign_request("PUT", &url, &mut headers, PayloadHash::Unsigned, &time)
            .unwrap_err();
        assert!(err.to_string().contains("x-amz-meta-name"), "{err}");
        assert!(!headers.contains_key(AUTHORIZATION));
    }

    #[test]
    fn canonical_query_reencodes_and_sorts() {
        assert_eq!(
            canonical_query(Some("prefix=a/b c&list-type=2&continuation-token=x%2By")),
            "continuation-token=x%2By&list-type=2&prefix=a%2Fb%20c"
        );
        assert_eq!(encode_path("dir/a b+c~.txt"), "dir/a%20b%2Bc~.txt");
    }

    #[test]
    fn credentials_load_from_env_then_profile() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("credentials");
        std::fs::write(
            &file,
            "[default]\naws_access_key_id = DEF\naws_secret_access_key = DEFSECRET\n\n[work]\naws_access_key_id=WORK\naws_secret_access_key=WS\naws_session_token=TOK\n",
        )
        .unwrap();
        let file_str = file.to_str().unwrap().to_string();
        let env_with = |pairs: Vec<(&'static str, String)>| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.clone())
            }
        };

        let env = env_with(vec![
            ("AWS_ACCESS_KEY_ID", "ENVID".into()),
            ("AWS_SECRET_ACCESS_KEY", "ENVSECRET".into()),
            ("AWS_SHARED_CREDENTIALS_FILE", file_str.clone()),
        ]);
        let (loaded, origin) = load_credentials(&env, None).unwrap().unwrap();
        assert_eq!(loaded.access_key_id, "ENVID");
        assert_eq!(origin, CredentialOrigin::Environment);

        let env = env_with(vec![
            ("AWS_SHARED_CREDENTIALS_FILE", file_str.clone()),
            ("AWS_PROFILE", "work".into()),
        ]);
        let (loaded, _) = load_credentials(&env, None).unwrap().unwrap();
        assert_eq!(loaded.access_key_id, "WORK");
        assert_eq!(loaded.session_token, Some(Secret::new("TOK")));

        let env = env_with(vec![("AWS_SHARED_CREDENTIALS_FILE", file_str.clone())]);
        assert_eq!(
            load_credentials(&env, None)
                .unwrap()
                .unwrap()
                .0
                .access_key_id,
            "DEF"
        );
        assert!(load_credentials(&env, Some("missing")).is_err());

        let env = env_with(vec![(
            "AWS_SHARED_CREDENTIALS_FILE",
            dir.path().join("none").to_str().unwrap().into(),
        )]);
        assert!(load_credentials(&env, None).unwrap().is_none());
        assert!(
            format!("{loaded:?}").contains("<redacted>") && !format!("{loaded:?}").contains("WS")
        );
    }
}
