//! XML data requests and exact-generation JSON metadata on the shared HTTP pool

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::Instant;

use eyre::{Result, bail, eyre};
use http::{HeaderMap, Method, StatusCode};
use serde::Deserialize;

use super::{GcsSelection, GcsSnapshot, Generation};
use crate::checksum::Crc32c;
use crate::client::{HttpClient, Response, status_error};
use crate::gcs_auth::{GcsTokenProvider, ProviderId};
use crate::retry::AttemptError;
use crate::sigv4::encode_query_component;
use crate::source::{Auth, GcsObject, RemoteObject, StoredCoding};
use crate::types::{RedactedUrl, parse_decimal};

pub(crate) type StagingPolicyCell = Arc<tokio::sync::Mutex<Option<(bool, Instant)>>>;

pub(crate) struct GcsClient {
    #[cfg(feature = "gcs-grpc")]
    pub(crate) direct: std::sync::OnceLock<Arc<super::direct::Router>>,
    provider: Option<Weak<ProviderId>>,
    origin: String,
    http: HttpClient,
    policies: std::sync::Mutex<BTreeMap<String, StagingPolicyCell>>,
}

impl GcsClient {
    pub(crate) fn new(
        provider: Option<&GcsTokenProvider>,
        emulator: Option<SocketAddr>,
        http: HttpClient,
    ) -> Self {
        Self {
            #[cfg(feature = "gcs-grpc")]
            direct: Default::default(),
            provider: provider.map(GcsTokenProvider::lifetime),
            origin: emulator.map_or_else(
                || "https://storage.googleapis.com".into(),
                |addr| format!("http://{addr}"),
            ),
            http,
            policies: Default::default(),
        }
    }

    pub(crate) fn staging_policy(&self, bucket: &str) -> StagingPolicyCell {
        self.policies
            .lock()
            .expect("policy cache")
            .entry(bucket.to_owned())
            .or_default()
            .clone()
    }

    pub(crate) fn in_use(&self) -> bool {
        self.provider
            .as_ref()
            .is_none_or(|id| id.strong_count() > 0)
    }
}

// XML preconditions always evaluate against the live object, so an explicitly pinned
// generation must be addressed via the URL query parameter to read retained older versions
pub(crate) enum GcsRequestTarget {
    Current,
    LiveGeneration(Generation),
    PinnedGeneration(Generation),
}

impl GcsRequestTarget {
    pub(crate) fn from_selection(selection: &GcsSelection) -> Self {
        match selection {
            GcsSelection::Current => Self::Current,
            GcsSelection::Listed(snapshot) => Self::LiveGeneration(snapshot.generation()),
            GcsSelection::Pinned(generation) => Self::PinnedGeneration(*generation),
        }
    }
}

// one provider can be used directly or through a probe with an unsigned fallback
pub(crate) struct GcsRead {
    #[cfg(feature = "gcs-grpc")]
    pub(crate) grpc: Option<super::grpc::Client>,
    pub(crate) client: Arc<GcsClient>,
    pub(crate) auth: Auth,
}

impl GcsRead {
    pub(crate) fn json(&self, path: &str) -> Result<RemoteObject> {
        Ok(RemoteObject::new(
            RedactedUrl::parse(&format!("{}/storage/v1/b/{path}", self.client.origin))?,
            self.auth.clone(),
        ))
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        object: &RemoteObject,
        mut headers: HeaderMap,
        target: GcsRequestTarget,
    ) -> Result<Response, AttemptError> {
        let url = match target {
            GcsRequestTarget::Current => {
                format!("{}{}", self.client.origin, object.url().expose().path())
            }
            GcsRequestTarget::LiveGeneration(generation) => {
                headers.insert("x-goog-if-generation-match", generation.get().into());
                format!("{}{}", self.client.origin, object.url().expose().path())
            }
            GcsRequestTarget::PinnedGeneration(generation) => format!(
                "{}{}?generation={generation}",
                self.client.origin,
                object.url().expose().path()
            ),
        };
        let url = RedactedUrl::parse(&url).map_err(AttemptError::Fatal)?;
        let target = RemoteObject::http(url, self.auth.clone(), StoredCoding::AcceptGzip);
        self.client.http.send_gcs(method, &target, &headers).await
    }

    async fn metadata(
        &self,
        object: &GcsObject,
        generation: Generation,
    ) -> Result<GcsSnapshot, AttemptError> {
        let key = encode_query_component(object.object.as_str());
        let target = self
            .json(&format!(
                "{}/o/{key}?generation={generation}",
                object.bucket
            ))
            .map_err(AttemptError::Fatal)?;
        let response = self
            .client
            .http
            .send(Method::GET, &target, &HeaderMap::new())
            .await?;
        if response.status() != StatusCode::OK {
            return Err(status_error(&self.client.http, response, "GCS metadata").await);
        }
        let body = self.client.http.read_body(response, 1 << 20).await?;
        let wire: WireObject = serde_json::from_slice(&body)
            .map_err(|_| AttemptError::fatal(eyre!("invalid GCS metadata")))?;
        let snapshot = wire.snapshot().map_err(AttemptError::Fatal)?;
        if snapshot.identity() != object || snapshot.generation() != generation {
            return Err(AttemptError::fatal(eyre!(
                "GCS metadata identifies a different object generation"
            )));
        }
        Ok(snapshot)
    }

    // the caller already holds a slot, including when a missing hash needs a metadata GET
    pub(crate) async fn snapshot(
        &self,
        object: &GcsObject,
        selection: &GcsSelection,
        response: &Response,
    ) -> Result<GcsSnapshot, AttemptError> {
        let evidence = Evidence::parse(response).map_err(AttemptError::Fatal)?;
        let generation = evidence.generation;
        if selection
            .generation()
            .is_some_and(|wanted| wanted != generation)
        {
            return Err(AttemptError::fatal(eyre!("GCS generation changed")));
        }
        let snapshot = match (evidence.length, evidence.crc) {
            (Some(stored_size), Some(crc32c)) => {
                let mut metadata = BTreeMap::new();
                for (name, value) in response.inner.headers() {
                    if let Some(key) = name.as_str().strip_prefix("x-goog-meta-") {
                        metadata.insert(
                            key.to_owned(),
                            String::from_utf8(value.as_bytes().to_vec()).map_err(|_| {
                                AttemptError::fatal(eyre!("invalid GCS metadata text"))
                            })?,
                        );
                    }
                }
                GcsSnapshot {
                    identity: object.clone(),
                    generation,
                    stored_size,
                    crc32c,
                    encoding: evidence.encoding.clone(),
                    metadata,
                }
            }
            _ => self.metadata(object, generation).await?,
        };
        evidence
            .check(&snapshot, snapshot.stored_size)
            .map_err(AttemptError::Fatal)?;
        if let GcsSelection::Listed(listed) = selection
            && (snapshot.stored_size != listed.stored_size
                || snapshot.crc32c != listed.crc32c
                || snapshot.encoding != listed.encoding)
        {
            return Err(AttemptError::fatal(eyre!(
                "GCS response disagrees with listing"
            )));
        }
        if snapshot.stored_size == 0 && snapshot.crc32c != Crc32c::default() {
            return Err(AttemptError::fatal(eyre!("empty object CRC32C mismatch")));
        }
        Ok(snapshot)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WireObject {
    bucket: String,
    name: String,
    generation: String,
    size: String,
    crc32c: Crc32c,
    content_encoding: Option<String>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
}

impl WireObject {
    pub(super) fn snapshot(self) -> Result<GcsSnapshot> {
        Ok(GcsSnapshot {
            identity: GcsObject {
                bucket: self.bucket.parse()?,
                object: self.name.parse()?,
            },
            generation: self.generation.parse()?,
            stored_size: parse_decimal(&self.size).ok_or_else(|| eyre!("invalid GCS size"))?,
            crc32c: self.crc32c,
            encoding: self
                .content_encoding
                .as_deref()
                .and_then(normalize_encoding),
            metadata: self.metadata,
        })
    }
}

// coding tokens are case insensitive and identity means no transformation
pub(super) fn normalize_encoding(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty() && !value.eq_ignore_ascii_case("identity"))
        .then(|| value.to_ascii_lowercase())
}

struct Evidence {
    generation: Generation,
    length: Option<u64>,
    stored: Option<u64>,
    encoding: Option<String>,
    crc: Option<Crc32c>,
}

impl Evidence {
    fn parse(response: &Response) -> Result<Self> {
        let headers = response.inner.headers();
        let field = |name: &str| -> Result<Option<&str>> {
            let mut fields = headers.get_all(name).iter();
            let value = fields.next().map(|h| h.to_str()).transpose()?;
            if fields.next().is_some() {
                bail!("ambiguous GCS {name} header");
            }
            Ok(value.map(str::trim))
        };
        let length = |name: &str| -> Result<Option<u64>> {
            field(name)?
                .map(|s| parse_decimal(s).ok_or_else(|| eyre!("invalid GCS {name}")))
                .transpose()
        };
        let encoding = field("content-encoding")?.and_then(normalize_encoding);
        if let Some(stored) = field("x-goog-stored-content-encoding")?
            && normalize_encoding(stored) != encoding
        {
            bail!("GCS transcoded the stored object");
        }
        Ok(Self {
            generation: field("x-goog-generation")?
                .ok_or_else(|| eyre!("missing GCS generation"))?
                .parse()?,
            length: length("content-length")?,
            stored: length("x-goog-stored-content-length")?,
            encoding,
            crc: Crc32c::from_headers(headers)?,
        })
    }

    fn check(&self, snapshot: &GcsSnapshot, expected: u64) -> Result<()> {
        if self.generation != snapshot.generation {
            bail!("GCS generation changed");
        }
        if self.length.is_some_and(|len| len != expected)
            || self.stored.is_some_and(|len| len != snapshot.stored_size)
            || self.encoding != snapshot.encoding
        {
            bail!("GCS stored length or encoding changed");
        }
        if self.crc.is_some_and(|crc| crc != snapshot.crc32c) {
            bail!("GCS object CRC32C changed");
        }
        Ok(())
    }
}

pub(crate) fn check_range(response: &Response, snapshot: &GcsSnapshot, length: u64) -> Result<()> {
    let evidence = Evidence::parse(response)?;
    // chunked gzip replies can omit Content-Length, the sink also counts the exact range bytes
    evidence.check(snapshot, length)
}
