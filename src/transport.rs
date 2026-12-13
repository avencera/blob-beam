//! The shared transport: one HTTP client, its settings and the request budget, so downloads
//! and uploads in one process draw from a single connection limit instead of each sizing its
//! own
//!
//! Reads go through [`crate::engine::Fetcher`]. Writes (`PUT`, `POST`, `DELETE`) go through
//! [`Transport::send_write`], which differs from the read path on purpose: it never follows a
//! redirect (a replayed write body could land on another host), it always sends an exact
//! `Content-Length`, and it times out on body progress rather than on reads

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use eyre::{Result, eyre};
use http::header::RETRY_AFTER;
use http::{HeaderMap, Method, StatusCode};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::checksum::Crc32c;
use crate::client::{HttpClient, Response, failure, read_status_error, status_error};
use crate::dns::{DnsMode, HostLookup};
use crate::gcs::{
    GcsSnapshot, GcsTransportMode,
    http::{GcsClient, GcsRead, GcsRequestTarget},
};
use crate::gcs_auth::{GcsCredentialKey, TokenError};
use crate::retry::{AttemptError, is_retryable_status, parse_retry_after};
use crate::s3proto::{S3Error, S3Reply};
use crate::sigv4::PayloadHash;
use crate::source::{Auth, RemoteObject};
use crate::types::{RedactedUrl, Sha256Hex};

/// An HTTP status that ended a request, with a message naming the redacted URL, any S3/GCS
/// error code and the bucket's region when S3 sends it
///
/// When a status fails a read, [`crate::upload::Uploader::head`],
/// [`crate::upload::Uploader::delete_object`] or [`WriteResponse::into_error`], the
/// [`eyre::Report`] carries this, so `report.downcast_ref::<StatusError>()` gives the status
/// without matching on its text. Redirects and transient errors (including token replacement
/// outages) end as text once retries run out
#[derive(Clone, Debug)]
pub struct StatusError {
    status: StatusCode,
    url: RedactedUrl,
    message: String,
    retry_after: Option<Duration>,
}

impl StatusError {
    /// Builds the error for `status` from the response headers and an already filtered error
    /// `detail`
    pub(crate) fn new(
        status: StatusCode,
        url: &RedactedUrl,
        headers: &HeaderMap,
        detail: Option<String>,
        context: &str,
        now: SystemTime,
    ) -> Self {
        let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        let retry_after =
            header(RETRY_AFTER.as_str()).and_then(|value| parse_retry_after(value, now));
        let mut message = format!("{context}: {url} returned {status}");
        if let Some(detail) = detail {
            message.push_str(&format!(" ({detail})"));
        }
        // the header comes from the server, so only a region-shaped value reaches the message
        if let Some(region) = header("x-amz-bucket-region").filter(|region| {
            !region.is_empty()
                && region.len() <= 32
                && region
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        }) {
            message.push_str(&format!(
                "; the bucket is in region {region}, pass --region {region}"
            ));
        }
        Self {
            status,
            url: url.clone(),
            message,
            retry_after,
        }
    }

    /// The status the server answered
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The URL the request went to, redacted
    pub fn url(&self) -> &RedactedUrl {
        &self.url
    }
}

impl fmt::Display for StatusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StatusError {}

impl From<StatusError> for AttemptError {
    /// `408`, `429` and `5xx` are transient (with any `Retry-After`), the rest fatal
    fn from(error: StatusError) -> Self {
        if is_retryable_status(error.status) {
            Self::Transient {
                reason: error.message,
                retry_after: error.retry_after,
            }
        } else {
            Self::Fatal(error.into())
        }
    }
}

/// What a read of one object found: the object, or one of the two statuses a caller often
/// handles instead of failing on
///
/// Any other status, a transport failure and running out of retries are the `Err` of the call
/// that returns this
#[derive(Debug)]
pub enum ObjectReply<T> {
    /// A `2xx`, with what it carried
    Found(T),
    /// `404`
    Missing(StatusError),
    /// `403`: denied, or, when the caller may not `s3:ListBucket` (say, a grant scoped to a
    /// prefix), S3's answer for a missing key, so it does not show whether the object exists
    Forbidden(StatusError),
}

impl<T> ObjectReply<T> {
    /// The found value, with `404` and `403` as errors
    pub fn into_found(self) -> Result<T> {
        match self {
            Self::Found(value) => Ok(value),
            Self::Missing(error) | Self::Forbidden(error) => Err(error.into()),
        }
    }

    /// The found value, `None` for `404`, and `403` as an error
    pub fn into_option(self) -> Result<Option<T>> {
        match self {
            Self::Found(value) => Ok(Some(value)),
            Self::Missing(_) => Ok(None),
            Self::Forbidden(error) => Err(error.into()),
        }
    }

    /// Applies `f` to the found value
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> ObjectReply<U> {
        match self {
            Self::Found(value) => ObjectReply::Found(f(value)),
            Self::Missing(error) => ObjectReply::Missing(error),
            Self::Forbidden(error) => ObjectReply::Forbidden(error),
        }
    }

    /// Applies the fallible `f` to the found value
    pub fn try_map<U>(self, f: impl FnOnce(T) -> Result<U>) -> Result<ObjectReply<U>> {
        Ok(match self {
            Self::Found(value) => ObjectReply::Found(f(value)?),
            Self::Missing(error) => ObjectReply::Missing(error),
            Self::Forbidden(error) => ObjectReply::Forbidden(error),
        })
    }
}

/// Client-level settings, owned by the [`Transport`] so every engine sharing it agrees on them
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransportConfig {
    /// Route selection for native Cloud Storage requests
    pub gcs_transport: GcsTransportMode,
    /// Shared request limit. gRPC reserves separate capacity for write status and cancellation
    pub connections: NonZeroUsize,
    /// The longest wait for response headers, any single body read, or upload body progress
    pub stall_timeout: Duration,
    /// Allow HTTP/2 instead of one HTTP/1.1 connection per request (needs the `http2` feature)
    pub http2: bool,
    /// How host names resolve: the system resolver per connection, or a rotating address pool
    /// that spreads connections across more of a host's front ends ([`DnsMode::Pool`])
    pub dns: DnsMode,
    /// Replace the connection pool once it is this old, so a long-lived transport reconnects
    /// (through [`TransportConfig::dns`], onto fresh addresses) instead of keeping its first
    /// connections for as long as they stay busy; requests in flight finish on the old
    /// connections. `None` keeps connections until they idle out or fail
    pub max_connection_age: Option<Duration>,
}

impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            gcs_transport: GcsTransportMode::Auto,
            connections: NonZeroUsize::new(16).expect("non-zero"),
            stall_timeout: Duration::from_secs(45),
            http2: false,
            dns: DnsMode::System,
            max_connection_age: None,
        }
    }
}

struct Inner {
    #[cfg(feature = "gcs-grpc")]
    grpc: std::sync::OnceLock<Arc<crate::gcs::grpc::Pool>>,
    #[cfg(feature = "gcs-grpc")]
    allow_direct: Result<bool, &'static str>,
    gcs: Mutex<HashMap<GcsCredentialKey, Arc<GcsClient>>>,
    emulator: Option<SocketAddr>,
    emulator_writer: Option<GcsCredentialKey>,
    client: HttpClient,
    budget: Arc<Semaphore>,
    config: TransportConfig,
}

/// The HTTP client plus the request budget; cloning is cheap and clones share both
#[derive(Clone)]
pub struct Transport {
    inner: Arc<Inner>,
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transport")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

impl Transport {
    /// Builds the client; fails if `http2` is asked for without the `http2` feature, or the
    /// max connection age is zero
    pub fn new(config: TransportConfig) -> Result<Self> {
        Self::build(config, None, None)
    }

    /// Builds the client looking hosts up with `lookup` instead of the system resolver, for
    /// [`DnsMode::System`] (one lookup per connection) and [`DnsMode::Pool`] alike; fails if a
    /// gRPC Cloud Storage transport is selected, and keeps automatic Cloud Storage requests on HTTP
    pub fn with_lookup(config: TransportConfig, lookup: Arc<dyn HostLookup>) -> Result<Self> {
        Self::build(config, Some(lookup), None)
    }

    /// Sends unsigned GCS requests to a local HTTP emulator
    pub fn with_gcs_emulator(config: TransportConfig, address: SocketAddr) -> Result<Self> {
        if !address.ip().is_loopback() {
            return Err(eyre!("GCS emulator must use loopback"));
        }
        Self::build(config, None, Some(address))
    }

    /// Enables authenticated writes to a loopback emulator with this test provider only
    pub fn with_gcs_write_emulator(
        config: TransportConfig,
        address: SocketAddr,
        provider: &crate::gcs_auth::GcsTokenProvider,
    ) -> Result<Self> {
        let mut transport = Self::with_gcs_emulator(config, address)?;
        Arc::get_mut(&mut transport.inner)
            .expect("new transport")
            .emulator_writer = Some(GcsCredentialKey::of(Some(provider)));
        Ok(transport)
    }

    fn build(
        config: TransportConfig,
        lookup: Option<Arc<dyn HostLookup>>,
        emulator: Option<SocketAddr>,
    ) -> Result<Self> {
        config.gcs_transport.supported()?;
        if lookup.is_some() && config.gcs_transport.grpc() {
            return Err(eyre!(
                "Transport::with_lookup does not support gRPC Cloud Storage transports"
            ));
        }
        Ok(Self {
            inner: Arc::new(Inner {
                #[cfg(feature = "gcs-grpc")]
                grpc: Default::default(),
                #[cfg(feature = "gcs-grpc")]
                allow_direct: if emulator.is_none()
                    && lookup.is_none()
                    && matches!(
                        config.gcs_transport,
                        GcsTransportMode::Grpc | GcsTransportMode::GrpcDirectPath
                    ) {
                    match std::env::var_os("GOOGLE_CLOUD_DISABLE_DIRECT_PATH") {
                        None => Ok(true),
                        Some(value) if value.eq_ignore_ascii_case("false") => Ok(true),
                        Some(value) if value.eq_ignore_ascii_case("true") => Ok(false),
                        _ => Err("GOOGLE_CLOUD_DISABLE_DIRECT_PATH must be true or false"),
                    }
                } else {
                    Ok(false)
                },
                gcs: Mutex::default(),
                emulator,
                emulator_writer: None,
                client: HttpClient::new(&config, lookup)?,
                budget: Arc::new(Semaphore::new(config.connections.get())),
                config,
            }),
        })
    }

    pub(crate) async fn gcs(&self, auth: &Auth) -> Result<GcsRead, AttemptError> {
        let provider = match auth {
            Auth::None => None,
            Auth::Bearer(source) if self.inner.emulator.is_none() => source.provider().await?,
            Auth::Bearer(crate::gcs_auth::BearerAuth::Provider(p))
                if self.inner.emulator_writer == Some(GcsCredentialKey::of(Some(p))) =>
            {
                Some(p.clone())
            }
            _ => {
                return Err(AttemptError::fatal(eyre!(
                    "invalid credentials for Cloud Storage endpoint"
                )));
            }
        };
        let key = GcsCredentialKey::of(provider.as_ref());
        let mut clients = self.inner.gcs.lock().expect("GCS client cache");
        let client = if let Some(client) = clients.get(&key) {
            client.clone()
        } else {
            // only a new credential can grow the cache
            clients.retain(|_, client| client.in_use());
            let client = Arc::new(GcsClient::new(
                provider.as_ref(),
                self.inner.emulator,
                self.client().clone(),
            ));
            clients.insert(key, client.clone());
            client
        };
        #[cfg(feature = "gcs-grpc")]
        let grpc_auth = match &auth {
            Auth::Bearer(source) if provider.is_some() => Some(source.clone()),
            _ => None,
        };
        let auth = if provider.is_some() {
            auth.clone()
        } else {
            Auth::None
        };
        #[cfg(feature = "gcs-grpc")]
        let direct = provider
            .as_ref()
            .and_then(crate::gcs_auth::alts::DefaultGce::selected)
            .map(|p| self.inner.allow_direct.map(|enabled| enabled.then_some(p)))
            .transpose()
            .map_err(|message| AttemptError::fatal(eyre!(message)))?
            .flatten()
            .map(|p| {
                client
                    .direct
                    .get_or_init(|| {
                        Arc::new(crate::gcs::direct::Router::new(
                            p,
                            self.client().routes.clone(),
                            self.config().max_connection_age,
                            crate::gcs::grpc::Pool::channel_count(self.config()),
                        ))
                    })
                    .clone()
            });
        Ok(GcsRead {
            client,
            auth,
            #[cfg(feature = "gcs-grpc")]
            grpc: self
                .config()
                .gcs_transport
                .grpc()
                .then(|| crate::gcs::grpc::Client {
                    direct,
                    auth: grpc_auth,
                    pool: self
                        .inner
                        .grpc
                        .get_or_init(|| {
                            Arc::new(crate::gcs::grpc::Pool::with_metrics(
                                self.client().routes.clone(),
                                self.config(),
                                self.inner.emulator,
                            ))
                        })
                        .clone(),
                }),
        })
    }

    /// Returns cumulative Cloud Storage data counters for this transport and its clones
    pub fn gcs_routes(&self) -> crate::gcs::GcsRoutes {
        self.client().routes.snapshot()
    }

    /// The settings
    pub fn config(&self) -> &TransportConfig {
        &self.inner.config
    }

    pub(crate) fn client(&self) -> &HttpClient {
        &self.inner.client
    }

    /// Waits for a slot in the request budget; the request may run while the permit lives
    pub(crate) async fn request_permit(&self) -> Result<OwnedSemaphorePermit> {
        self.inner
            .budget
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| eyre!("request budget closed"))
    }

    /// Gets the stored representation and any required evidence under the caller's request slot
    pub(crate) async fn whole(
        &self,
        object: &RemoteObject,
        headers: &HeaderMap,
    ) -> Result<(Response, Option<GcsSnapshot>), AttemptError> {
        let Some((identity, selection)) = object.gcs() else {
            return Ok((
                self.client().send(Method::GET, object, headers).await?,
                None,
            ));
        };
        let client = self.gcs(object.auth()).await?;
        let response = client
            .send(
                Method::GET,
                object,
                headers.clone(),
                GcsRequestTarget::from_selection(selection),
            )
            .await?;
        let snapshot = if response.status() == StatusCode::OK {
            Some(client.snapshot(identity, selection, &response).await?)
        } else {
            None
        };
        Ok((response, snapshot))
    }

    /// One `GET` of a small whole body (a listing, a manifest) under a budget permit: the body
    /// on `200`, [`ObjectReply::Missing`] for `404`, [`ObjectReply::Forbidden`] for `403`, and
    /// any other status classified as the read path does
    pub(crate) async fn get_bytes(
        &self,
        object: &RemoteObject,
        headers: &HeaderMap,
        limit: usize,
    ) -> Result<ObjectReply<Bytes>, AttemptError> {
        let _permit = self.request_permit().await.map_err(AttemptError::Fatal)?;
        let client = self.client();
        #[cfg(feature = "gcs-grpc")]
        if let Some((id, selection)) = object.gcs()
            && let Some(grpc) = self.gcs(object.auth()).await?.grpc
        {
            let snapshot = match grpc.snapshot(id, selection, object.url()).await? {
                ObjectReply::Found(s) => s,
                ObjectReply::Forbidden(e) => return Ok(ObjectReply::Forbidden(e)),
                ObjectReply::Missing(e) => return Ok(ObjectReply::Missing(e)),
            };
            if snapshot.stored_size() > limit as u64 {
                return Err(AttemptError::fatal(eyre!("GCS body exceeds limit")));
            }
            let mut buf = Vec::with_capacity(snapshot.stored_size() as usize);
            if snapshot.stored_size() > 0 {
                let range = crate::ByteRange::new(0, snapshot.stored_size() - 1).expect("nonempty");
                grpc.read(
                    self.config().gcs_transport,
                    &snapshot,
                    selection,
                    range,
                    crate::gcs::grpc::Sink::Memory(&mut buf),
                )
                .await?;
            }
            if Crc32c::of(&buf) != snapshot.crc32c() {
                return Err(AttemptError::fatal(eyre!("GCS CRC32C mismatch")));
            }
            return Ok(ObjectReply::Found(buf.into()));
        }
        let (response, snapshot) = self.whole(object, headers).await?;
        match response.status() {
            StatusCode::OK => {
                let data = client.read_body(response, limit).await?;
                if let Some(snapshot) = snapshot
                    && (data.len() as u64 != snapshot.stored_size()
                        || Crc32c::of(&data) != snapshot.crc32c())
                {
                    return Err(AttemptError::fatal(eyre!(
                        "GCS stored length or CRC32C mismatch"
                    )));
                }
                Ok(ObjectReply::Found(data))
            }
            StatusCode::NOT_FOUND => Ok(ObjectReply::Missing(
                read_status_error(client, response, "GET").await,
            )),
            StatusCode::FORBIDDEN => Ok(ObjectReply::Forbidden(
                read_status_error(client, response, "GET").await,
            )),
            _ => Err(status_error(client, response, "GET").await),
        }
    }

    /// One `GET` of a small S3 body under a budget permit: the body on `200`, and the S3 error
    /// document of any other status that is not worth retrying (so a caller can tell
    /// `NoSuchUpload` from `AccessDenied`); retryable statuses and bodies that are not S3 errors
    /// are classified as the read path does
    pub(crate) async fn get_s3(
        &self,
        object: &RemoteObject,
        headers: &HeaderMap,
        limit: usize,
    ) -> Result<S3Reply<Bytes>, AttemptError> {
        let _permit = self.request_permit().await.map_err(AttemptError::Fatal)?;
        let client = self.client();
        let response = client.send(Method::GET, object, headers).await?;
        let status = response.status();
        if status == StatusCode::OK {
            return client
                .read_body(response, limit)
                .await
                .map(S3Reply::Success);
        }
        if is_retryable_status(status) {
            return Err(status_error(client, response, "GET").await);
        }
        let url = response.url.clone();
        let response_headers = response.inner.headers().clone();
        let body = client
            .read_body(response, 16 * 1024)
            .await
            .unwrap_or_default();
        match S3Error::parse(&body) {
            Some(error) => Ok(S3Reply::Error(error)),
            None => Err(failure(
                status,
                &url,
                &response_headers,
                None,
                "GET",
                SystemTime::now(),
            )),
        }
    }

    /// One `HEAD` under a budget permit: the headers for any `2xx`, [`ObjectReply::Missing`]
    /// for `404`, [`ObjectReply::Forbidden`] for `403`, and any other status classified as the
    /// read path does
    pub(crate) async fn head(
        &self,
        object: &RemoteObject,
        headers: &HeaderMap,
    ) -> Result<ObjectReply<HeaderMap>, AttemptError> {
        let _permit = self.request_permit().await.map_err(AttemptError::Fatal)?;
        let client = self.client();
        let response = client.send(Method::HEAD, object, headers).await?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(ObjectReply::Missing(
                read_status_error(client, response, "HEAD").await,
            )),
            StatusCode::FORBIDDEN => Ok(ObjectReply::Forbidden(
                read_status_error(client, response, "HEAD").await,
            )),
            status if status.is_success() => {
                Ok(ObjectReply::Found(response.inner.headers().clone()))
            }
            _ => Err(status_error(client, response, "HEAD").await),
        }
    }

    /// Sends one write request under a budget permit and reads its (small) response body
    ///
    /// Any status other than a redirect comes back as a [`WriteResponse`] for the caller to
    /// classify. A `401` retries once if a different bearer token is available, otherwise the
    /// original response is returned. Transport failures, a body that makes no progress for
    /// `stall_timeout`, and no response headers within `stall_timeout` of the body's last byte are
    /// [`AttemptError::Transient`]. A redirect, a success that arrives before the whole body
    /// was sent, and a caller-supplied `Host` header are [`AttemptError::Fatal`]. Once the call
    /// returns, any body bytes not yet sent are cut off and their connection closed, so a write
    /// never runs on outside its permit
    pub async fn send_write(
        &self,
        request: WriteRequest<'_>,
    ) -> Result<WriteResponse, AttemptError> {
        let _permit = self.request_permit().await.map_err(AttemptError::Fatal)?;
        self.inner.client.send_write(request).await
    }

    /// Waits for a slot in `lane`'s cap, when given, and then for one in the request budget
    pub(crate) async fn request_slot(&self, lane: Option<&Arc<LaneCap>>) -> Result<RequestSlot> {
        let lane = match lane {
            Some(lane) => Some(lane.acquire().await),
            None => None,
        };
        Ok(RequestSlot {
            _permit: self.request_permit().await?,
            _lane: lane,
        })
    }

    /// Waits for a slot in `gate` (either a raw [`LaneCap`] or a fair-share [`LaneShare`]), when
    /// given, and then for one in the request budget
    pub(crate) async fn request_slot_in(&self, gate: Option<&LaneGate>) -> Result<RequestSlot> {
        let lane = match gate {
            Some(LaneGate::Cap(cap)) => Some(cap.acquire().await),
            Some(LaneGate::Share(share)) => Some(share.acquire().await),
            None => None,
        };
        Ok(RequestSlot {
            _permit: self.request_permit().await?,
            _lane: lane,
        })
    }

    /// Like [`Transport::send_write`], counting this request in `active` (and updating `peak`)
    /// while it holds its request permit on the wire, holding a slot in `lane`'s cap as well
    /// when given, and cancelling cleanly before admission (returning `Ok(None)`) if `stop`
    /// fires while waiting for either
    ///
    /// Returns the [`RequestSlot`] alongside the response so the caller can classify fatal S3
    /// statuses and signal `stop` before releasing the slot to queued waiters
    pub(crate) async fn send_write_tracked(
        &self,
        request: WriteRequest<'_>,
        gcs_data: bool,
        lane: Option<&Arc<LaneCap>>,
        active: Option<&AtomicUsize>,
        plan_active: Option<(&AtomicUsize, &AtomicUsize)>,
        stop: Option<(&AtomicBool, &Notify)>,
    ) -> Result<Option<(WriteResponse, RequestSlot)>, AttemptError> {
        let permit = match stop {
            Some((stopped, notify)) => {
                if stopped.load(Ordering::Acquire) {
                    return Ok(None);
                }
                let acquire = self.request_slot(lane);
                tokio::pin!(acquire);
                let stop_fut = async {
                    loop {
                        let notified = notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if stopped.load(Ordering::Acquire) {
                            return;
                        }
                        notified.await;
                    }
                };
                tokio::pin!(stop_fut);
                let permit = tokio::select! {
                    biased;
                    () = &mut stop_fut => return Ok(None),
                    res = &mut acquire => res.map_err(AttemptError::Fatal)?,
                };
                if stopped.load(Ordering::Acquire) {
                    return Ok(None);
                }
                permit
            }
            None => self.request_slot(lane).await.map_err(AttemptError::Fatal)?,
        };
        let guard = active.map(|a| ActiveGuard::enter(a, plan_active));
        let result = self.inner.client.send_upload(request, gcs_data).await;
        drop(guard);
        match result {
            Ok(response) => Ok(Some((response, permit))),
            Err(err) => {
                if matches!(err, AttemptError::Fatal(_))
                    && let Some((stopped, notify)) = stop
                {
                    stopped.store(true, Ordering::Release);
                    notify.notify_waiters();
                }
                drop(permit);
                Err(err)
            }
        }
    }
}

/// A request's place on the wire: its permit in the request budget and, for a capped lane, its
/// slot in that lane's cap; the permit is released first
pub(crate) struct RequestSlot {
    _permit: OwnedSemaphorePermit,
    _lane: Option<LanePermit>,
}

/// Either a shared [`LaneCap`] or one participant's fair-share handle on it
#[derive(Clone)]
pub(crate) enum LaneGate {
    Cap(Arc<LaneCap>),
    Share(Arc<LaneShare>),
}

/// A cap on how many requests one lane of an upload or download plan holds or waits for on the
/// [`Transport`] at once, which another lane lowers while it has work so it always finds
/// requests free
///
/// A lane takes a slot here before its request permit, so its requests holding or queued for
/// permits never exceed the cap. Lowering the cap waits for nothing: requests over the new cap
/// finish as usual and no new one starts until the lane is back under it.
///
/// Participants that join through [`LaneCap::join`] share the cap with work-conserving max-min
/// fairness so one large file cannot monopolize every connection while other files start up or
/// run beside it.
pub(crate) struct LaneCap {
    state: Mutex<LaneState>,
    freed: Notify,
}

struct LaneState {
    held: usize,
    limit: usize,
    members: HashMap<u64, MemberState>,
    next_id: u64,
}

enum MemberPhase {
    /// Probing or preparing before range workers spawn; reserves up to `estimated` slots
    Starting { estimated: usize },
    /// Workers spawned; demand tracks live non-sleeping workers
    Active { workers: usize },
}

struct MemberState {
    held: usize,
    waiting: usize,
    phase: MemberPhase,
    notify: Arc<Notify>,
}

impl MemberState {
    fn demand(&self, limit: usize) -> usize {
        match self.phase {
            MemberPhase::Starting { estimated } => estimated.max(self.held).min(limit),
            MemberPhase::Active { workers } => workers.max(self.held).min(limit),
        }
    }
}

enum WakePlan {
    None,
    One(Arc<Notify>),
    Many(Vec<Arc<Notify>>),
}

impl WakePlan {
    fn notify(self) {
        match self {
            Self::None => {}
            Self::One(notify) => notify.notify_one(),
            Self::Many(notifies) => {
                for notify in notifies {
                    notify.notify_waiters();
                }
            }
        }
    }
}

fn effective_member_limit(state: &LaneState) -> usize {
    let member_held: usize = state.members.values().map(|m| m.held).sum();
    let untracked = state.held.saturating_sub(member_held);
    state.limit.saturating_sub(untracked)
}

fn water_level(members: &HashMap<u64, MemberState>, limit: usize) -> usize {
    let mut remaining = limit;
    let mut level = 0usize;
    loop {
        let mut uncapped = 0usize;
        let mut next_cap = usize::MAX;
        for member in members.values() {
            let demand = member.demand(limit);
            if demand > level {
                uncapped += 1;
                next_cap = next_cap.min(demand);
            }
        }
        if uncapped == 0 {
            return level;
        }
        let step = (remaining / uncapped).min(next_cap - level);
        if step == 0 {
            return level;
        }
        level += step;
        remaining -= step * uncapped;
    }
}

fn can_admit_member_at(state: &LaneState, id: u64, member_limit: usize, base: usize) -> bool {
    let Some(me) = state.members.get(&id) else {
        return true;
    };
    if state.members.len() <= 1 {
        return true;
    }
    if me.held < base {
        return true;
    }
    if me.held > base {
        return false;
    }
    let other_reserved: usize = state
        .members
        .iter()
        .filter(|(other_id, _)| **other_id != id)
        .map(|(_, other)| other.demand(member_limit).min(base).max(other.held))
        .sum();
    me.held + 1 + other_reserved <= member_limit
}

fn can_admit_member(state: &LaneState, id: u64) -> bool {
    if state.held >= state.limit {
        return false;
    }
    if state.members.len() <= 1 {
        return true;
    }
    let member_limit = effective_member_limit(state);
    let base = water_level(&state.members, member_limit);
    can_admit_member_at(state, id, member_limit, base)
}

/// Computes which waiting members can take a slot now; O(members^2) under the lane lock
/// (bounded by `--file-concurrency`, typically 4-32)
fn wake_plan(state: &LaneState) -> WakePlan {
    if state.held >= state.limit || state.members.is_empty() {
        return WakePlan::None;
    }
    let member_limit = effective_member_limit(state);
    let base = water_level(&state.members, member_limit);
    let free = state.limit - state.held;
    if free == 1 {
        let best = state
            .members
            .iter()
            .filter(|(id, member)| {
                member.waiting > 0 && can_admit_member_at(state, **id, member_limit, base)
            })
            .min_by_key(|(id, member)| (member.held, **id))
            .map(|(_, member)| member.notify.clone());
        match best {
            Some(notify) => WakePlan::One(notify),
            None => WakePlan::None,
        }
    } else {
        let targets: Vec<Arc<Notify>> = state
            .members
            .iter()
            .filter(|(id, member)| {
                member.waiting > 0 && can_admit_member_at(state, **id, member_limit, base)
            })
            .map(|(_, member)| member.notify.clone())
            .collect();
        if targets.is_empty() {
            WakePlan::None
        } else {
            WakePlan::Many(targets)
        }
    }
}

impl LaneCap {
    /// A cap of `limit` requests
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(LaneState {
                held: 0,
                limit,
                members: HashMap::new(),
                next_id: 0,
            }),
            freed: Notify::new(),
        })
    }

    /// Registers one file as a fair-share participant in this lane until the returned handle
    /// drops; `estimated_demand` reserves its share during startup before workers spawn
    pub(crate) fn join(self: &Arc<Self>, estimated_demand: usize) -> Arc<LaneShare> {
        let notify = Arc::new(Notify::new());
        let id = {
            let mut state = self.state.lock().expect("lane cap lock");
            let id = state.next_id;
            state.next_id += 1;
            state.members.insert(
                id,
                MemberState {
                    held: 0,
                    waiting: 0,
                    phase: MemberPhase::Starting {
                        estimated: estimated_demand.max(1),
                    },
                    notify: notify.clone(),
                },
            );
            id
        };
        Arc::new(LaneShare {
            cap: self.clone(),
            id,
            notify,
        })
    }

    /// Waits until the lane holds fewer slots than its cap, then takes one
    async fn acquire(self: &Arc<Self>) -> LanePermit {
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            {
                let mut state = self.state.lock().expect("lane cap lock");
                if state.held < state.limit {
                    state.held += 1;
                    return LanePermit {
                        cap: self.clone(),
                        member: None,
                    };
                }
            }
            freed.await;
        }
    }

    /// Moves the cap to `limit`; raising it wakes every waiter, since several may fit now
    pub(crate) fn set_limit(&self, limit: usize) {
        let (raised, wake) = {
            let mut state = self.state.lock().expect("lane cap lock");
            let raised = limit > state.limit;
            state.limit = limit;
            let wake = if raised {
                wake_plan(&state)
            } else {
                WakePlan::None
            };
            (raised, wake)
        };
        if raised {
            self.freed.notify_waiters();
            wake.notify();
        }
    }
}

/// One file's fair-share membership in a [`LaneCap`], unregistered on drop
pub(crate) struct LaneShare {
    cap: Arc<LaneCap>,
    id: u64,
    notify: Arc<Notify>,
}

impl LaneShare {
    /// Adjusts this member's startup reservation (for example, `0` while reading a resumed file
    /// from disk before workers spawn) and wakes any member whose share grows
    pub(crate) fn set_starting(&self, estimated: usize) {
        let wake = {
            let mut state = self.cap.state.lock().expect("lane cap lock");
            if let Some(member) = state.members.get_mut(&self.id) {
                member.phase = MemberPhase::Starting { estimated };
            }
            wake_plan(&state)
        };
        wake.notify();
    }

    /// Transitions this member from startup estimation to live worker demand and returns one
    /// guard per worker; each guard releases its worker's demand when dropped or paused
    pub(crate) fn enter_active(self: &Arc<Self>, workers: usize) -> Vec<WorkerDemandGuard> {
        let wake = {
            let mut state = self.cap.state.lock().expect("lane cap lock");
            if let Some(member) = state.members.get_mut(&self.id) {
                member.phase = MemberPhase::Active { workers };
            }
            wake_plan(&state)
        };
        wake.notify();
        (0..workers)
            .map(|_| WorkerDemandGuard {
                share: self.clone(),
                active: true,
            })
            .collect()
    }

    async fn acquire(self: &Arc<Self>) -> LanePermit {
        struct WaitGuard<'a> {
            cap: &'a LaneCap,
            id: u64,
            waiting: bool,
        }
        impl Drop for WaitGuard<'_> {
            fn drop(&mut self) {
                if self.waiting {
                    let wake = {
                        let mut state = self.cap.state.lock().expect("lane cap lock");
                        if let Some(member) = state.members.get_mut(&self.id) {
                            member.waiting -= 1;
                        }
                        wake_plan(&state)
                    };
                    wake.notify();
                }
            }
        }

        let mut guard = {
            let mut state = self.cap.state.lock().expect("lane cap lock");
            if can_admit_member(&state, self.id) {
                state.held += 1;
                if let Some(member) = state.members.get_mut(&self.id) {
                    member.held += 1;
                }
                return LanePermit {
                    cap: self.cap.clone(),
                    member: Some(self.id),
                };
            }
            if let Some(member) = state.members.get_mut(&self.id) {
                member.waiting += 1;
            }
            WaitGuard {
                cap: &self.cap,
                id: self.id,
                waiting: true,
            }
        };

        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.cap.state.lock().expect("lane cap lock");
                if can_admit_member(&state, self.id) {
                    state.held += 1;
                    if let Some(member) = state.members.get_mut(&self.id) {
                        member.held += 1;
                        member.waiting -= 1;
                    }
                    guard.waiting = false;
                    return LanePermit {
                        cap: self.cap.clone(),
                        member: Some(self.id),
                    };
                }
            }
            notified.await;
        }
    }
}

impl Drop for LaneShare {
    fn drop(&mut self) {
        let wake = {
            let mut state = self.cap.state.lock().expect("lane cap lock");
            state.members.remove(&self.id);
            wake_plan(&state)
        };
        wake.notify();
    }
}

/// Counts one active download worker in its [`LaneShare`], releasing that demand on drop or
/// while paused during retry backoff
pub(crate) struct WorkerDemandGuard {
    share: Arc<LaneShare>,
    active: bool,
}

impl WorkerDemandGuard {
    /// Temporarily releases this worker's demand (e.g. while sleeping on retry backoff)
    pub(crate) fn pause(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let wake = {
            let mut state = self.share.cap.state.lock().expect("lane cap lock");
            if let Some(member) = state.members.get_mut(&self.share.id)
                && let MemberPhase::Active { workers } = &mut member.phase
            {
                *workers = workers.saturating_sub(1);
            }
            wake_plan(&state)
        };
        wake.notify();
    }

    /// Restores this worker's demand after a pause
    pub(crate) fn resume(&mut self) {
        if self.active {
            return;
        }
        self.active = true;
        let mut state = self.share.cap.state.lock().expect("lane cap lock");
        if let Some(member) = state.members.get_mut(&self.share.id)
            && let MemberPhase::Active { workers } = &mut member.phase
        {
            *workers += 1;
        }
    }
}

impl Drop for WorkerDemandGuard {
    fn drop(&mut self) {
        self.pause();
    }
}

/// A slot in a [`LaneCap`], given back on drop
struct LanePermit {
    cap: Arc<LaneCap>,
    member: Option<u64>,
}

impl Drop for LanePermit {
    fn drop(&mut self) {
        let wake = {
            let mut state = self.cap.state.lock().expect("lane cap lock");
            state.held -= 1;
            if let Some(id) = self.member
                && let Some(member) = state.members.get_mut(&id)
            {
                member.held -= 1;
            }
            wake_plan(&state)
        };
        self.cap.freed.notify_one();
        wake.notify();
    }
}

/// Decrements active-request counters when a tracked write finishes or is cancelled
pub(crate) struct ActiveGuard<'a> {
    active: &'a AtomicUsize,
    plan_active: Option<&'a AtomicUsize>,
}

impl<'a> ActiveGuard<'a> {
    pub(crate) fn enter(
        active: &'a AtomicUsize,
        plan: Option<(&'a AtomicUsize, &'a AtomicUsize)>,
    ) -> Self {
        active.fetch_add(1, Ordering::Relaxed);
        let plan_active = plan.map(|(current, peak)| {
            let now = current.fetch_add(1, Ordering::Relaxed) + 1;
            peak.fetch_max(now, Ordering::Relaxed);
            current
        });
        Self {
            active,
            plan_active,
        }
    }
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
        if let Some(plan_active) = self.plan_active {
            plan_active.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// The methods [`Transport::send_write`] sends
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteMethod {
    /// `PUT`: `PutObject`, `UploadPart`
    Put,
    /// `POST`: `CreateMultipartUpload`, `CompleteMultipartUpload`
    Post,
    /// `DELETE`: `AbortMultipartUpload`, `DeleteObject`
    Delete,
}

impl WriteMethod {
    /// The HTTP method
    pub fn as_method(self) -> Method {
        match self {
            Self::Put => Method::PUT,
            Self::Post => Method::POST,
            Self::Delete => Method::DELETE,
        }
    }
}

/// A request body and the payload hash that goes with it; the hash is computed from the bytes
/// here, so the two cannot disagree
#[derive(Clone, Debug)]
pub struct WriteBody {
    bytes: Bytes,
    payload: PayloadHash,
}

impl WriteBody {
    /// No body; its SHA-256 is a constant, so it is always sent as a signed payload
    pub fn empty() -> Self {
        Self::sha256(Bytes::new())
    }

    /// `bytes` sent as `UNSIGNED-PAYLOAD`, relying on TLS and S3 checksums for integrity
    pub fn unsigned(bytes: Bytes) -> Self {
        Self {
            bytes,
            payload: PayloadHash::Unsigned,
        }
    }

    /// `bytes` with their SHA-256 in the signature, for buckets that refuse unsigned payloads;
    /// hashes the whole body now, so call it off the async runtime for large bodies
    pub fn sha256(bytes: Bytes) -> Self {
        Self {
            payload: PayloadHash::Sha256(Sha256Hex::digest(&bytes)),
            bytes,
        }
    }

    /// `bytes` signed with `digest`, their SHA-256 computed earlier (off the async runtime)
    pub(crate) fn with_sha256(bytes: Bytes, digest: Sha256Hex) -> Self {
        Self {
            bytes,
            payload: PayloadHash::Sha256(digest),
        }
    }

    /// The body length, sent as `Content-Length`
    pub fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    /// Whether the body is empty
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The payload hash the request is signed with
    pub fn payload(&self) -> PayloadHash {
        self.payload
    }

    pub(crate) fn into_bytes(self) -> Bytes {
        self.bytes
    }
}

/// Called with the size of each body slice as it is handed to the connection: bytes sent, which
/// says nothing about whether the server accepted the request
pub type SendProgress = Arc<dyn Fn(u64) + Send + Sync>;

/// The default cap on a write response body; S3 write replies are small XML documents
pub const DEFAULT_WRITE_RESPONSE_LIMIT: usize = 1 << 20;

/// One write request
pub struct WriteRequest<'a> {
    /// The method
    pub method: WriteMethod,
    /// The exact URL, query included
    pub url: &'a RedactedUrl,
    /// How the request authenticates; SigV4 signs every `x-amz-*` header and `If-Match`/
    /// `If-None-Match` in `headers`
    pub auth: &'a Auth,
    /// Request headers; `Content-Length` and the signing headers are set by the transport
    pub headers: HeaderMap,
    /// The body
    pub body: WriteBody,
    /// Body progress, if the caller wants it
    pub progress: Option<SendProgress>,
    /// The largest response body read; a larger one fails the request
    pub response_limit: usize,
}

impl<'a> WriteRequest<'a> {
    /// A request with no extra headers, no progress callback and the default response limit
    pub fn new(method: WriteMethod, url: &'a RedactedUrl, auth: &'a Auth, body: WriteBody) -> Self {
        Self {
            method,
            url,
            auth,
            headers: HeaderMap::new(),
            body,
            progress: None,
            response_limit: DEFAULT_WRITE_RESPONSE_LIMIT,
        }
    }
}

impl fmt::Debug for WriteRequest<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteRequest")
            .field("method", &self.method)
            .field("url", self.url)
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}

/// A write's response, read whole: any status but a redirect
pub struct WriteResponse {
    /// The status
    pub status: StatusCode,
    /// The response headers (ETag, checksums, version ID)
    pub headers: HeaderMap,
    /// The response body, at most the request's `response_limit`; empty for an error status
    /// whose body could not be read (the status alone is the outcome)
    pub body: Bytes,
    /// The URL the request went to, redacted
    pub url: RedactedUrl,
    /// Why the bearer token could not be replaced after this write returned `401`
    pub token_error: Option<TokenError>,
}

impl fmt::Debug for WriteResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteResponse")
            .field("status", &self.status)
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}
impl WriteResponse {
    /// A response header as text, if present and visible ASCII
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }

    /// The S3 error document in the body, if there is one
    pub fn s3_error(&self) -> Option<S3Error> {
        S3Error::parse(&self.body)
    }

    /// Whether this `401` response carries a transient bearer-token replacement error
    pub(crate) fn has_transient_token_error(&self) -> bool {
        self.status == StatusCode::UNAUTHORIZED
            && self
                .token_error
                .as_ref()
                .is_some_and(TokenError::is_transient)
    }

    /// Classifies an unexpected status like the read path does: `408`, `429` and `5xx` are
    /// transient (honoring `Retry-After`), as is a `401` with a transient token replacement
    /// error. Other statuses are fatal. The status message carries only the
    /// S3 error code and safe request ID, since an error `Message` can quote the request's
    /// query (an upload ID) that the redacted URL hides
    pub fn into_error(self, context: &str) -> AttemptError {
        if self.has_transient_token_error()
            && let Some(error) = &self.token_error
        {
            return AttemptError::transient(error.to_string());
        }
        failure(
            self.status,
            &self.url,
            &self.headers,
            self.s3_error().map(|error| error.to_string()),
            context,
            SystemTime::now(),
        )
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "gcs-grpc")]
    #[tokio::test]
    async fn directpath_setting_does_not_block_unrelated_transports() {
        const CHILD: &str = "BB_TEST_DIRECT_SETTING";
        if std::env::var_os(CHILD).is_some() {
            let transport = Transport::new(TransportConfig::default()).unwrap();
            assert_eq!(transport.gcs_routes(), Default::default());
            use crate::gcs_auth::{BearerAuth, alts::test_support::attached};
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let probe = attached(listener.local_addr().unwrap());
            let serve = tokio::spawn(async move {
                let (mut io, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(io.read_u8().await.unwrap());
                }
                let body =
                    r#"{"access_token":"temporary","expires_in":3600,"token_type":"Bearer"}"#;
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                io.write_all(reply.as_bytes()).await.unwrap();
            });
            let auth = Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe));
            assert!(
                transport
                    .gcs(&auth)
                    .await
                    .is_ok_and(|client| client.grpc.is_none())
            );
            let preferred = Transport::new(TransportConfig {
                gcs_transport: GcsTransportMode::Grpc,
                ..TransportConfig::default()
            })
            .unwrap();
            let Err(AttemptError::Fatal(error)) = preferred.gcs(&auth).await else {
                panic!("expected a DirectPath setting error");
            };
            assert_eq!(
                error.to_string(),
                "GOOGLE_CLOUD_DISABLE_DIRECT_PATH must be true or false"
            );
            serve.await.unwrap();
            return;
        }
        let outcome = std::process::Command::new(std::env::current_exe().unwrap())
            .env(CHILD, "yes")
            .env("GOOGLE_CLOUD_DISABLE_DIRECT_PATH", "invalid")
            .args([
                "--exact",
                "transport::tests::directpath_setting_does_not_block_unrelated_transports",
            ])
            .output()
            .unwrap();
        assert!(outcome.status.success());
        assert!(String::from_utf8_lossy(&outcome.stdout).contains("1 passed"));
    }

    #[tokio::test]
    async fn gcs_metadata_can_retry_unsigned_after_account_removal() {
        use crate::client::AttemptAuth;
        use crate::gcs_auth::{BearerAuth, MetadataProbe, MetadataServer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server =
            MetadataServer::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let serve = tokio::spawn(async move {
            for (status, body) in [
                (
                    "200 OK",
                    r#"{"access_token":"first","expires_in":3600,"token_type":"Bearer"}"#,
                ),
                ("404 Not Found", ""),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                let reply = format!(
                    "HTTP/1.1 {status}\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let probe = MetadataProbe::new(server);
        let auth = Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe.clone()));
        let transport = Transport::new(TransportConfig::default()).unwrap();
        let client = transport.gcs(&auth).await.unwrap();
        let object = client.json("bucket/o").unwrap();
        let attempt = AttemptAuth::for_request(object.auth()).await.unwrap();
        assert!(matches!(
            attempt.after_unauthorized().await.unwrap(),
            Some(AttemptAuth::None)
        ));
        assert!(probe.provider().await.unwrap().is_none());
        serve.await.unwrap();
    }

    #[tokio::test]
    async fn gcs_discards_clients_after_their_providers_are_dropped() {
        use crate::gcs_auth::{BearerAuth, GcsTokenProvider};
        use crate::source::BearerToken;

        let transport = Transport::new(TransportConfig::default()).unwrap();
        for _ in 0..10 {
            let auth = Auth::Bearer(BearerAuth::Provider(GcsTokenProvider::static_token(
                BearerToken::parse("temporary").unwrap(),
            )));
            transport.gcs(&auth).await.unwrap();
        }
        assert_eq!(transport.inner.gcs.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn clients_follow_provider_identity() {
        use crate::gcs_auth::{BearerAuth, GcsTokenProvider};
        use crate::source::BearerToken;
        let transport = Transport::new(TransportConfig::default()).unwrap();
        let auth = || {
            Auth::Bearer(BearerAuth::Provider(GcsTokenProvider::static_token(
                BearerToken::parse("same").unwrap(),
            )))
        };
        let first = auth();
        let second = auth();
        let client = transport.gcs(&first).await.unwrap().client;
        assert!(Arc::ptr_eq(
            &client,
            &transport.clone().gcs(&first.clone()).await.unwrap().client
        ));
        assert!(!Arc::ptr_eq(
            &client,
            &transport.gcs(&second).await.unwrap().client
        ));
        assert!(!Arc::ptr_eq(
            &client,
            &transport.gcs(&Auth::None).await.unwrap().client
        ));
        assert_eq!(transport.inner.gcs.lock().unwrap().len(), 3);
    }

    use std::time::Duration;

    use super::*;

    #[test]
    fn a_status_error_keeps_only_a_region_shaped_hint() {
        let url = RedactedUrl::parse("https://bucket.s3.amazonaws.com/key").unwrap();
        let message = |region: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-bucket-region", region.parse().unwrap());
            StatusError::new(
                StatusCode::MOVED_PERMANENTLY,
                &url,
                &headers,
                None,
                "GET",
                SystemTime::now(),
            )
            .to_string()
        };
        assert!(message("eu-west-2").ends_with("pass --region eu-west-2"));
        let hostile = message("token=ASIAEXAMPLE secret");
        assert!(!hostile.contains("ASIA"), "{hostile}");
        assert!(!hostile.contains("region"), "{hostile}");
    }

    fn held(cap: &LaneCap) -> usize {
        cap.state.lock().unwrap().held
    }

    #[tokio::test]
    async fn a_lane_cap_admits_up_to_its_limit_and_follows_it_down_and_up() {
        let cap = LaneCap::new(2);
        let first = cap.acquire().await;
        let second = cap.acquire().await;
        let waiting = |cap: &Arc<LaneCap>| {
            let cap = cap.clone();
            tokio::spawn(async move { cap.acquire().await })
        };
        let third = waiting(&cap);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!third.is_finished(), "the cap is full");

        // lowered under what is held: nothing is taken back, and a release admits no one
        cap.set_limit(1);
        drop(first);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!third.is_finished());
        assert_eq!(held(&cap), 1);

        // raised: the waiter fits again and is woken
        cap.set_limit(3);
        let third = tokio::time::timeout(Duration::from_secs(1), third)
            .await
            .expect("raising the cap wakes its waiters")
            .unwrap();
        assert_eq!(held(&cap), 2);
        drop((second, third));
        assert_eq!(held(&cap), 0);

        // a release under the cap wakes one waiter
        let cap = LaneCap::new(1);
        let only = cap.acquire().await;
        let next = waiting(&cap);
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(only);
        tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .expect("a release wakes a waiter")
            .unwrap();
    }

    #[tokio::test]
    async fn fair_lane_splits_slots_across_concurrent_members_and_reclaims_unused() {
        let cap = LaneCap::new(10);
        let a = cap.join(10);
        let b = cap.join(10);
        let _guards_a = a.enter_active(10);
        let _guards_b = b.enter_active(10);

        // `a` can take its fair share of 5 immediately, and the 6th blocks because `b` needs 5
        let mut held_a = Vec::new();
        for _ in 0..5 {
            held_a.push(a.acquire().await);
        }
        let extra_a = tokio::spawn({
            let a = a.clone();
            async move { a.acquire().await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!extra_a.is_finished(), "a must leave b's 5 slots free");

        // `b` takes 2 slots, then reduces its live workers to 2 (releasing 3 unused slots to `a`)
        let mut held_b = Vec::new();
        for _ in 0..2 {
            held_b.push(b.acquire().await);
        }
        let mut guards_b = _guards_b;
        guards_b.truncate(2);

        let sixth = tokio::time::timeout(Duration::from_secs(1), extra_a)
            .await
            .expect("reducing b's demand wakes a")
            .unwrap();
        held_a.push(sixth);
        for _ in 0..2 {
            held_a.push(a.acquire().await);
        }
        assert_eq!(held(&cap), 10);

        drop(held_b);
        drop(guards_b);
        drop(b);
        // once `b` is gone, `a` can take all 10 slots
        for _ in 0..2 {
            held_a.push(a.acquire().await);
        }
        assert_eq!(held(&cap), 10);
        drop(held_a);
        assert_eq!(held(&cap), 0);
    }

    #[tokio::test]
    async fn fair_lane_reserves_starting_member_share_and_handles_cancellation() {
        let cap = LaneCap::new(5);
        // `b` is still probing (`Starting`) with estimated demand 5
        let a = cap.join(5);
        let b = cap.join(5);
        let _guards_a = a.enter_active(5);

        // `water_level([5, 5], 5) == 2`, plus 1 remainder slot leaves 2 for `b`
        let mut held_a = Vec::new();
        for _ in 0..3 {
            held_a.push(a.acquire().await);
        }
        let fourth_a = tokio::spawn({
            let a = a.clone();
            async move { a.acquire().await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!fourth_a.is_finished(), "starting member keeps its 2 slots");

        // cancelling a waiter updates waiting count cleanly
        fourth_a.abort();
        let _ = fourth_a.await;

        // dropping `b`'s startup reservation to 0 (e.g. while rehashing on disk) releases its slots
        b.set_starting(0);
        let a4 = a.acquire().await;
        let a5 = a.acquire().await;
        assert_eq!(held(&cap), 5);
        drop((a4, a5));
        b.set_starting(5);

        // `b` gets both of its reserved slots immediately
        let b1 = b.acquire().await;
        let b2 = b.acquire().await;
        assert_eq!(held(&cap), 5);

        // lowering the cap under held and then raising it wakes waiters cleanly
        cap.set_limit(3);
        let waiter_b = tokio::spawn({
            let b = b.clone();
            async move { b.acquire().await }
        });
        drop(held_a.pop());
        drop(held_a.pop());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter_b.is_finished());

        cap.set_limit(6);
        let b3 = tokio::time::timeout(Duration::from_secs(1), waiter_b)
            .await
            .expect("raising the cap wakes waiting fair-share member")
            .unwrap();
        drop((b1, b2, b3, held_a));
        assert_eq!(held(&cap), 0);
    }

    #[tokio::test]
    async fn fair_lane_gives_single_member_full_budget_and_pauses_retry_demand() {
        let cap = LaneCap::new(4);
        let a = cap.join(4);
        let mut guards_a = a.enter_active(4);
        let mut held_a = Vec::new();
        for _ in 0..4 {
            held_a.push(a.acquire().await);
        }
        assert_eq!(held(&cap), 4);

        // `b` joins and starts active with 4 workers; pausing 2 of `a`'s workers lets `b` take
        // their slots as `a` releases them
        let b = cap.join(4);
        let _guards_b = b.enter_active(4);
        guards_a[0].pause();
        guards_a[1].pause();
        held_a.truncate(2);
        let b1 = b.acquire().await;
        let b2 = b.acquire().await;
        assert_eq!(held(&cap), 4);
        guards_a[0].resume();
        guards_a[1].resume();
        drop((b1, b2, held_a));
        assert_eq!(held(&cap), 0);
    }

    #[cfg(feature = "gcs-grpc")]
    #[tokio::test]
    async fn auto_stays_on_http_for_default_gce_with_either_lookup() -> Result<()> {
        use crate::dns::{Answer, HostLookup};
        use crate::gcs_auth::{BearerAuth, alts::test_support::attached};
        use futures::future::BoxFuture;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        struct NoopLookup;
        impl HostLookup for NoopLookup {
            fn lookup(&self, _host: &str) -> BoxFuture<'static, std::io::Result<Answer>> {
                Box::pin(async { Err(std::io::Error::other("unused")) })
            }
        }

        let meta = TcpListener::bind("127.0.0.1:0").await?;
        let addr = meta.local_addr()?;
        let server = tokio::spawn(async move {
            let (mut socket, _) = meta.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await;
            let body = r#"{"access_token":"tok","token_type":"Bearer","expires_in":3600}"#;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(reply.as_bytes()).await;
        });

        let auth = Auth::Bearer(BearerAuth::MetadataOrUnsigned(attached(addr)));
        let custom = Transport::with_lookup(TransportConfig::default(), Arc::new(NoopLookup))?;
        assert!(
            custom
                .gcs(&auth)
                .await
                .map_err(|e| e.into_report(1))?
                .grpc
                .is_none()
        );

        let plain = Transport::new(TransportConfig::default())?;
        assert!(
            plain
                .gcs(&auth)
                .await
                .map_err(|e| e.into_report(1))?
                .grpc
                .is_none()
        );
        let grpc = Transport::new(TransportConfig {
            gcs_transport: GcsTransportMode::Grpc,
            ..TransportConfig::default()
        })?;
        assert!(
            grpc.gcs(&auth)
                .await
                .map_err(|e| e.into_report(1))?
                .grpc
                .is_some()
        );

        server.await?;
        Ok(())
    }
}
