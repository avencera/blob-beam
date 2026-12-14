//! Object sources (`https://`, `s3://`, `gs://`) and their resolution to request URLs plus auth

use std::fmt;
use std::net::IpAddr;
use std::num::NonZeroU16;
use std::str::FromStr;
use std::sync::Arc;

use eyre::{Result, bail, eyre};
use http::HeaderValue;
use url::Url;

use crate::gcs::{GcsBucketName, GcsKey, GcsSelection};
use crate::gcs_auth::{BearerAuth, GcsAuth};
use crate::sigv4::{S3Signer, Secret, encode_path, encode_query_component};
use crate::types::RedactedUrl;

/// An S3 (or S3-compatible) bucket name: 1-255 of `[A-Za-z0-9._-]`
///
/// Lowercase DNS-style names (no `_`, `.` or uppercase) may be addressed virtual-hosted; the rest
/// always go path-style
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BucketName(String);

impl BucketName {
    /// The bucket name
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the name is a single DNS label usable as a virtual-hosted subdomain
    pub fn is_dns_label(&self) -> bool {
        let name = &self.0;
        (3..=63).contains(&name.len())
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            && !name.starts_with('-')
            && !name.ends_with('-')
    }
}

impl FromStr for BucketName {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty() || text.len() > 255 {
            bail!("bucket name must be 1-255 characters: {text:?}");
        }
        if !text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            bail!("bucket name may only hold letters, digits, '.', '_' and '-': {text:?}");
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for BucketName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An S3 object key: non-empty, at most 1024 bytes, no NUL, no `.` or `..` segment
///
/// Dot segments are refused because the `url` crate would normalize them away from the request
/// path, and S3 would then serve (and sign) a different key
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct S3Key(String);

impl S3Key {
    /// The key
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for S3Key {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if text.is_empty() || text.len() > 1024 {
            bail!("S3 key must be 1-1024 bytes");
        }
        if text.contains('\0') {
            bail!("S3 key must not contain NUL");
        }
        if text
            .split('/')
            .any(|segment| segment == "." || segment == "..")
        {
            bail!("S3 keys with '.' or '..' segments are not supported: {text:?}");
        }
        Ok(Self(text.to_string()))
    }
}

impl fmt::Display for S3Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A key prefix to list under: empty, or ending in `/` once normalized
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct S3Prefix(String);

impl S3Prefix {
    /// Normalizes `raw` so it names a "directory": a non-empty prefix gains a trailing `/`
    pub fn directory(raw: &str) -> Result<Self> {
        if raw.is_empty() {
            return Ok(Self::default());
        }
        let prefix = if raw.ends_with('/') {
            raw.to_string()
        } else {
            format!("{raw}/")
        };
        prefix.trim_end_matches('/').parse::<S3Key>()?;
        Ok(Self(prefix))
    }

    /// The prefix
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A `gs://bucket/object` location
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GcsObject {
    /// The bucket
    pub bucket: GcsBucketName,
    /// The object name
    pub object: GcsKey,
}

/// An `s3://bucket/key` location
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct S3Object {
    /// The bucket
    pub bucket: BucketName,
    /// The key
    pub key: S3Key,
}

/// Where an object comes from, parsed once from a CLI argument or manifest entry
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ObjectSource {
    /// A direct `http(s)://` URL: CloudFront, S3 or GCS signed URLs, or plain HTTPS
    Http(RedactedUrl),
    /// An S3 or S3-compatible object, addressed through the resolver's [`S3Endpoint`]
    S3(S3Object),
    /// A Google Cloud Storage object over `https://storage.googleapis.com`
    Gcs(GcsObject),
}

impl ObjectSource {
    /// The redacted display form
    pub fn display(&self) -> String {
        match self {
            Self::Http(url) => url.to_string(),
            Self::S3(object) => format!("s3://{}/{}", object.bucket, object.key),
            Self::Gcs(object) => format!("gs://{}/{}", object.bucket, object.object),
        }
    }

    /// The last path segment, used as a default file name
    pub fn file_name(&self) -> Option<String> {
        match self {
            Self::Http(url) => url.file_name(),
            Self::S3(object) => last_name(object.key.as_str()),
            Self::Gcs(object) => last_name(object.object.as_str()),
        }
    }
}

fn last_name(key: &str) -> Option<String> {
    key.rsplit('/')
        .find(|part| !part.is_empty())
        .map(str::to_string)
}

impl fmt::Display for ObjectSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display())
    }
}

/// Splits `scheme://bucket/rest` after the scheme prefix
fn split_bucket(rest: &str, scheme: &str) -> Result<(BucketName, String)> {
    let (bucket, key) = rest
        .split_once('/')
        .ok_or_else(|| eyre!("{scheme}:// URL needs a bucket and a key: {scheme}://{rest}"))?;
    Ok((bucket.parse()?, key.to_string()))
}

impl FromStr for ObjectSource {
    type Err = eyre::Report;

    fn from_str(text: &str) -> Result<Self> {
        if let Some(rest) = text.strip_prefix("s3://") {
            let (bucket, key) = split_bucket(rest, "s3")?;
            return Ok(Self::S3(S3Object {
                bucket,
                key: key.parse()?,
            }));
        }
        if let Some(rest) = text.strip_prefix("gs://") {
            let (bucket, object) = rest
                .split_once('/')
                .ok_or_else(|| eyre!("expected gs://bucket/object"))?;
            return Ok(Self::Gcs(GcsObject {
                bucket: bucket.parse()?,
                object: object.parse()?,
            }));
        }
        if text.starts_with("http://") || text.starts_with("https://") {
            return Ok(Self::Http(RedactedUrl::parse(text)?));
        }
        bail!("unsupported source (expected https://, http://, s3:// or gs://)")
    }
}

impl TryFrom<String> for ObjectSource {
    type Error = eyre::Report;

    fn try_from(text: String) -> Result<Self> {
        text.parse()
    }
}

/// How S3 requests address the bucket
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Addressing {
    /// Virtual-hosted (`bucket.host`) unless the bucket is not a DNS label or the endpoint is an
    /// IP address or `localhost`
    #[default]
    Auto,
    /// Always `host/bucket/key`
    PathStyle,
}

/// The S3 endpoint and region requests go to
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Endpoint {
    /// A custom endpoint (R2, B2, MinIO, Wasabi, Tigris, GCS interop, ...); `None` is AWS
    pub endpoint_url: Option<Url>,
    /// The signing region (`auto` for R2)
    pub region: String,
    /// Virtual-hosted or path-style
    pub addressing: Addressing,
}

impl Default for S3Endpoint {
    fn default() -> Self {
        Self {
            endpoint_url: None,
            region: "us-east-1".to_string(),
            addressing: Addressing::Auto,
        }
    }
}

impl S3Endpoint {
    /// Builds an endpoint, checking the custom URL has no query, fragment or userinfo
    pub fn new(endpoint_url: Option<&str>, region: &str, addressing: Addressing) -> Result<Self> {
        if region.is_empty()
            || !region
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            bail!("region must be letters, digits and '-': {region:?}");
        }
        let endpoint_url = endpoint_url
            .map(|raw| {
                let url = Url::parse(raw).map_err(|err| eyre!("invalid endpoint URL: {err}"))?;
                if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
                    bail!("endpoint URL must be http(s)://host[:port][/path]");
                }
                if url.query().is_some() || url.fragment().is_some() || !url.username().is_empty() {
                    bail!("endpoint URL must not carry a query, fragment or credentials");
                }
                Ok(url)
            })
            .transpose()?;
        Ok(Self {
            endpoint_url,
            region: region.to_string(),
            addressing,
        })
    }

    fn path_style_for(&self, bucket: &BucketName) -> bool {
        if self.addressing == Addressing::PathStyle || !bucket.is_dns_label() {
            return true;
        }
        match &self.endpoint_url {
            Some(url) => match url.host() {
                Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)) => true,
                Some(url::Host::Domain(domain)) => {
                    domain == "localhost"
                        || domain.ends_with(".localhost")
                        || domain.parse::<IpAddr>().is_ok()
                }
                None => true,
            },
            None => false,
        }
    }

    /// The base URL for a bucket (`.../` virtual-hosted or `.../bucket` path-style) and the path
    /// prefix keys are appended to
    fn bucket_base(&self, bucket: &BucketName) -> (String, String) {
        let (scheme, host, port, base_path) = match &self.endpoint_url {
            Some(url) => (
                url.scheme().to_string(),
                url.host_str().unwrap_or_default().to_string(),
                url.port(),
                url.path().trim_end_matches('/').to_string(),
            ),
            None => (
                "https".to_string(),
                format!("s3.{}.amazonaws.com", self.region),
                None,
                String::new(),
            ),
        };
        let port = port.map(|port| format!(":{port}")).unwrap_or_default();
        if self.path_style_for(bucket) {
            (
                format!("{scheme}://{host}{port}"),
                format!("{base_path}/{}", encode_path(bucket.as_str())),
            )
        } else {
            (format!("{scheme}://{bucket}.{host}{port}"), base_path)
        }
    }

    /// The object URL for `bucket`/`key`
    pub fn object_url(&self, bucket: &BucketName, key: &S3Key) -> Result<RedactedUrl> {
        let (origin, path) = self.bucket_base(bucket);
        exact_url(&format!("{origin}{path}/{}", encode_path(key.as_str())))
    }

    /// The `ListObjectsV2` URL for one page of keys that start with `prefix` (any string, not
    /// only a directory-style [`S3Prefix`]), after continuation `token`, asking for at most
    /// `max_keys` keys (S3 lists at most 1,000 a page however many are asked for)
    pub fn list_url(
        &self,
        bucket: &BucketName,
        prefix: &str,
        token: Option<&str>,
        max_keys: Option<NonZeroU16>,
    ) -> Result<RedactedUrl> {
        let (origin, path) = self.bucket_base(bucket);
        let path = if path.is_empty() {
            "/".to_string()
        } else {
            path
        };
        // already in SigV4 canonical order: continuation-token, list-type, max-keys, prefix
        let mut query = Vec::new();
        if let Some(token) = token {
            query.push(format!(
                "continuation-token={}",
                encode_query_component(token)
            ));
        }
        query.push("list-type=2".to_string());
        if let Some(max_keys) = max_keys {
            query.push(format!("max-keys={max_keys}"));
        }
        query.push(format!("prefix={}", encode_query_component(prefix)));
        exact_url(&format!("{origin}{path}?{}", query.join("&")))
    }
}

impl S3Endpoint {
    /// The `ListMultipartUploads` URL for one page of uploads whose keys start with `prefix`,
    /// starting after `marker` (`key-marker`, `upload-id-marker`)
    pub fn uploads_url(
        &self,
        bucket: &BucketName,
        prefix: &str,
        marker: Option<(&str, &str)>,
    ) -> Result<RedactedUrl> {
        let (origin, path) = self.bucket_base(bucket);
        let path = if path.is_empty() {
            "/".to_string()
        } else {
            path
        };
        let mut query = Vec::new();
        if let Some((key, _)) = marker {
            query.push(format!("key-marker={}", encode_query_component(key)));
        }
        query.push(format!("prefix={}", encode_query_component(prefix)));
        if let Some((_, upload_id)) = marker {
            query.push(format!(
                "upload-id-marker={}",
                encode_query_component(upload_id)
            ));
        }
        query.push("uploads".to_string());
        exact_url(&format!("{origin}{path}?{}", query.join("&")))
    }
}

/// Parses a URL built from encoded parts and checks the `url` crate kept its path verbatim
fn exact_url(raw: &str) -> Result<RedactedUrl> {
    let url = RedactedUrl::parse(raw)?;
    let expected_path = raw
        .split_once("://")
        .and_then(|(_, rest)| rest.find('/').map(|index| &rest[index..]))
        .map(|path| path.split_once('?').map_or(path, |(path, _)| path))
        .unwrap_or("/");
    if url.expose().path() != expected_path {
        bail!("request path for {url} would be rewritten; this key cannot be addressed");
    }
    Ok(url)
}

/// How S3 requests authenticate
#[derive(Clone, Debug)]
pub enum S3Auth {
    /// Unsigned requests (public buckets, VPC-endpoint policies)
    Unsigned,
    /// AWS SigV4
    SigV4(Arc<S3Signer>),
}

/// An OAuth 2.0 bearer token: non-empty visible ASCII without spaces, so it always makes a
/// valid `Authorization` header; `Debug` never shows it
#[derive(Clone, PartialEq, Eq)]
pub struct BearerToken(Secret);

impl BearerToken {
    /// Checks `token` can go in an `Authorization: Bearer` header; the error never quotes it
    pub fn parse(token: &str) -> Result<Self> {
        if token.is_empty() || token.len() > 8 * 1024 {
            bail!("a bearer token must be 1-8192 characters");
        }
        if !token.bytes().all(|byte| byte.is_ascii_graphic()) {
            bail!("a bearer token may only hold visible ASCII without spaces");
        }
        Ok(Self(Secret::new(token)))
    }

    /// The token, for the `Authorization` header only
    pub fn expose(&self) -> &str {
        self.0.expose()
    }

    /// `Bearer <token>`, marked sensitive so HTTP tooling never logs it
    pub fn header_value(&self) -> HeaderValue {
        let mut value = HeaderValue::from_str(&format!("Bearer {}", self.expose()))
            .expect("parse admits only visible ASCII");
        value.set_sensitive(true);
        value
    }
}

impl fmt::Debug for BearerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BearerToken(<redacted>)")
    }
}

/// How one request authenticates against its original origin
#[derive(Clone, Debug)]
pub enum Auth {
    /// No auth headers (presigned URLs carry theirs in the query)
    None,
    /// SigV4 headers, signed per request and per redirect hop
    SigV4(Arc<S3Signer>),
    /// `Authorization: Bearer ...`, its token fetched for each attempt and replaced once when
    /// the server answers `401` to a token that can be refreshed
    Bearer(BearerAuth),
}

impl From<&GcsAuth> for Auth {
    fn from(auth: &GcsAuth) -> Self {
        match auth {
            GcsAuth::Unsigned => Self::None,
            GcsAuth::Bearer(source) => Self::Bearer(source.clone()),
        }
    }
}

/// A resolved request target: the URL plus how to authenticate to it
#[derive(Clone, Debug)]
pub struct RemoteObject(Arc<RemoteKind>);

#[derive(Clone, Debug)]
enum RemoteKind {
    Http {
        url: RedactedUrl,
        auth: Auth,
        coding: StoredCoding,
    },
    Gcs {
        url: RedactedUrl,
        object: GcsObject,
        auth: Auth,
        selection: GcsSelection,
    },
}

/// Which content coding requests accept; the client never decodes, so the bytes on disk are
/// always the bytes the server sent
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StoredCoding {
    /// No `Accept-Encoding` header
    #[default]
    Identity,
    /// `Accept-Encoding: gzip`, which GCS needs to send an object stored with
    /// `Content-Encoding: gzip` as stored; without it GCS decompresses on the fly, which
    /// ignores `Range` and yields bytes that no longer match the stored hash
    AcceptGzip,
}

impl RemoteObject {
    /// A target with `auth` and no content coding
    pub fn new(url: RedactedUrl, auth: Auth) -> Self {
        Self::http(url, auth, StoredCoding::Identity)
    }

    /// An HTTP target with explicit content negotiation
    pub fn http(url: RedactedUrl, auth: Auth, coding: StoredCoding) -> Self {
        Self(Arc::new(RemoteKind::Http { url, auth, coding }))
    }

    /// The request URL with redacted display
    pub fn url(&self) -> &RedactedUrl {
        match self.0.as_ref() {
            RemoteKind::Http { url, .. } | RemoteKind::Gcs { url, .. } => url,
        }
    }

    /// Authentication for the original origin
    pub fn auth(&self) -> &Auth {
        match self.0.as_ref() {
            RemoteKind::Http { auth, .. } | RemoteKind::Gcs { auth, .. } => auth,
        }
    }

    /// The requested content coding
    pub fn coding(&self) -> StoredCoding {
        match self.0.as_ref() {
            RemoteKind::Http { coding, .. } => *coding,
            RemoteKind::Gcs { .. } => StoredCoding::AcceptGzip,
        }
    }

    /// The literal object name and generation selection for a native Cloud Storage read
    pub fn gcs(&self) -> Option<(&GcsObject, &GcsSelection)> {
        match self.0.as_ref() {
            RemoteKind::Http { .. } => None,
            RemoteKind::Gcs {
                object, selection, ..
            } => Some((object, selection)),
        }
    }

    /// Keeps a bulk size probe's generation on the subsequent data request
    pub(crate) fn bind_snapshot(&mut self, snapshot: crate::gcs::GcsSnapshot) {
        let RemoteKind::Gcs {
            object, selection, ..
        } = Arc::make_mut(&mut self.0)
        else {
            unreachable!("only native GCS probes return snapshots")
        };
        debug_assert_eq!(object, snapshot.identity());
        *selection = GcsSelection::Listed(Arc::new(snapshot));
    }

    /// An unauthenticated target
    pub fn plain(url: RedactedUrl) -> Self {
        Self::new(url, Auth::None)
    }
}

/// Turns [`ObjectSource`]s into [`RemoteObject`]s with one S3 endpoint/auth and GCS auth
#[derive(Clone, Debug)]
pub struct SourceResolver {
    /// The S3 endpoint
    pub s3_endpoint: S3Endpoint,
    /// S3 auth
    pub s3_auth: S3Auth,
    /// GCS auth; [`GcsAuth::discover`] finds it the way Google's client libraries do
    pub gcs_auth: GcsAuth,
}

impl Default for SourceResolver {
    fn default() -> Self {
        Self {
            s3_endpoint: S3Endpoint::default(),
            s3_auth: S3Auth::Unsigned,
            gcs_auth: GcsAuth::Unsigned,
        }
    }
}

impl SourceResolver {
    /// Resolves a source to its request URL and auth
    pub fn resolve(&self, source: &ObjectSource) -> Result<RemoteObject> {
        match source {
            ObjectSource::Http(url) => Ok(RemoteObject::plain(url.clone())),
            ObjectSource::S3(S3Object { bucket, key }) => Ok(RemoteObject::new(
                self.s3_endpoint.object_url(bucket, key)?,
                self.s3_request_auth(),
            )),
            ObjectSource::Gcs(object) => self.resolve_gcs(object, GcsSelection::Current),
        }
    }

    /// Resolves a GCS read with a generation or listing constraint
    pub fn resolve_gcs(&self, object: &GcsObject, selection: GcsSelection) -> Result<RemoteObject> {
        if let GcsSelection::Listed(snapshot) = &selection
            && snapshot.identity() != object
        {
            bail!("GCS listing belongs to another object");
        }
        let url = exact_url(&format!(
            "https://storage.googleapis.com/{}/{}",
            object.bucket,
            encode_path(object.object.as_str())
        ))?;
        Ok(RemoteObject(Arc::new(RemoteKind::Gcs {
            url,
            object: object.clone(),
            auth: self.gcs_request_auth(),
            selection,
        })))
    }

    /// The auth GCS requests carry
    pub fn gcs_request_auth(&self) -> Auth {
        Auth::from(&self.gcs_auth)
    }

    /// The auth S3 requests (objects and listings) carry
    pub fn s3_request_auth(&self) -> Auth {
        match &self.s3_auth {
            S3Auth::Unsigned => Auth::None,
            S3Auth::SigV4(signer) => Auth::SigV4(signer.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(raw: &str) -> S3Object {
        match raw.parse::<ObjectSource>().unwrap() {
            ObjectSource::S3(object) => object,
            other => panic!("{other:?}"),
        }
    }

    fn url_for(endpoint: &S3Endpoint, raw: &str) -> String {
        let object = object(raw);
        endpoint
            .object_url(&object.bucket, &object.key)
            .unwrap()
            .expose()
            .to_string()
    }

    #[test]
    fn aws_virtual_hosted_and_path_style() {
        let aws = S3Endpoint::new(None, "us-west-2", Addressing::Auto).unwrap();
        assert_eq!(
            url_for(&aws, "s3://pmc-oa-opendata/oa_comm/a b+c.txt"),
            "https://pmc-oa-opendata.s3.us-west-2.amazonaws.com/oa_comm/a%20b%2Bc.txt"
        );
        assert_eq!(
            url_for(&aws, "s3://my.dotted.bucket/k"),
            "https://s3.us-west-2.amazonaws.com/my.dotted.bucket/k"
        );
        let forced = S3Endpoint::new(None, "us-east-1", Addressing::PathStyle).unwrap();
        assert_eq!(
            url_for(&forced, "s3://bucket/k/x"),
            "https://s3.us-east-1.amazonaws.com/bucket/k/x"
        );
    }

    #[test]
    fn s3_compatible_endpoints() {
        let r2 = S3Endpoint::new(
            Some("https://acct123.r2.cloudflarestorage.com"),
            "auto",
            Addressing::Auto,
        )
        .unwrap();
        assert_eq!(
            url_for(&r2, "s3://data/x.bin"),
            "https://data.acct123.r2.cloudflarestorage.com/x.bin"
        );
        let minio =
            S3Endpoint::new(Some("http://127.0.0.1:9000"), "us-east-1", Addressing::Auto).unwrap();
        assert_eq!(
            url_for(&minio, "s3://data/x.bin"),
            "http://127.0.0.1:9000/data/x.bin"
        );
        let local = S3Endpoint::new(
            Some("http://localhost:9000/"),
            "us-east-1",
            Addressing::Auto,
        )
        .unwrap();
        assert_eq!(
            url_for(&local, "s3://data/x.bin"),
            "http://localhost:9000/data/x.bin"
        );
        let based = S3Endpoint::new(
            Some("https://gw.example.com/s3/"),
            "us-east-1",
            Addressing::PathStyle,
        )
        .unwrap();
        assert_eq!(
            url_for(&based, "s3://data/x.bin"),
            "https://gw.example.com/s3/data/x.bin"
        );
        let b2 = S3Endpoint::new(
            Some("https://s3.us-west-004.backblazeb2.com"),
            "us-west-004",
            Addressing::Auto,
        )
        .unwrap();
        assert_eq!(
            url_for(&b2, "s3://Mixed_Case/x"),
            "https://s3.us-west-004.backblazeb2.com/Mixed_Case/x"
        );
        assert!(S3Endpoint::new(Some("https://h/?x=1"), "us-east-1", Addressing::Auto).is_err());
    }

    #[test]
    fn list_urls_are_canonical() {
        let aws = S3Endpoint::default();
        let bucket: BucketName = "pmc-oa-opendata".parse().unwrap();
        let prefix = S3Prefix::directory("oa_comm/xml").unwrap();
        assert_eq!(
            aws.list_url(&bucket, prefix.as_str(), Some("tok/=+"), None)
                .unwrap()
                .expose()
                .as_str(),
            "https://pmc-oa-opendata.s3.us-east-1.amazonaws.com/?continuation-token=tok%2F%3D%2B&list-type=2&prefix=oa_comm%2Fxml%2F"
        );
        let minio =
            S3Endpoint::new(Some("http://127.0.0.1:9000"), "us-east-1", Addressing::Auto).unwrap();
        assert_eq!(
            minio
                .list_url(&bucket, "", None, None)
                .unwrap()
                .expose()
                .as_str(),
            "http://127.0.0.1:9000/pmc-oa-opendata?list-type=2&prefix="
        );
        // any key prefix, not only a directory, with a page size
        assert_eq!(
            minio
                .list_url(
                    &bucket,
                    "run 1/a.bin.part-",
                    Some("t"),
                    NonZeroU16::new(250)
                )
                .unwrap()
                .expose()
                .as_str(),
            "http://127.0.0.1:9000/pmc-oa-opendata?continuation-token=t&list-type=2&max-keys=250&prefix=run%201%2Fa.bin.part-"
        );
    }

    #[test]
    fn sources_parse_strictly() {
        assert!("s3://bucket".parse::<ObjectSource>().is_err());
        assert!("s3://bucket/".parse::<ObjectSource>().is_err());
        assert!("s3://bucket/a/../b".parse::<ObjectSource>().is_err());
        assert!("ftp://h/x".parse::<ObjectSource>().is_err());
        let gcs: ObjectSource = "gs://gcp-public-data/a b".parse().unwrap();
        let resolved = SourceResolver::default().resolve(&gcs).unwrap();
        assert_eq!(
            resolved.url().expose().as_str(),
            "https://storage.googleapis.com/gcp-public-data/a%20b"
        );
        assert_eq!(gcs.file_name().as_deref(), Some("a b"));
        // GCS objects are fetched as stored, S3 and plain URLs ask for no coding
        assert_eq!(resolved.coding(), StoredCoding::AcceptGzip);
        let s3: ObjectSource = "s3://bucket/k".parse().unwrap();
        let resolver = SourceResolver::default();
        assert_eq!(
            resolver.resolve(&s3).unwrap().coding(),
            StoredCoding::Identity
        );
        let http: ObjectSource = "https://h/k".parse().unwrap();
        assert_eq!(
            resolver.resolve(&http).unwrap().coding(),
            StoredCoding::Identity
        );
    }
}
