//! The HTTP client: HTTP/1.1 connection per range worker, exact bytes (no decompression), a
//! per-read stall timeout instead of a whole-request timeout, and manual redirects that drop
//! auth when they leave the original origin, never downgrade to `http`, and never carry a
//! signed query to another origin
//!
//! Writes take a separate path that never follows redirects and watches body progress; see
//! [`crate::transport::Transport::send_write`]

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use eyre::{Result, WrapErr, bail, eyre};
use http::header::{
    ACCEPT_ENCODING, AUTHORIZATION, CONTENT_LENGTH, HOST, LOCATION, TRANSFER_ENCODING,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use http_body::{Frame, SizeHint};
use tokio::time::Instant;

use crate::dns::{AddrPool, DnsMode, HostLookup, LookupResolver, SystemLookup};
use crate::gcs_auth::{BearerAuth, TokenError};
use crate::retry::AttemptError;
use crate::sigv4::{AmzDate, PayloadHash, S3Signer};
use crate::source::{Auth, BearerToken, RemoteObject, StoredCoding};
use crate::transport::{
    SendProgress, StatusError, TransportConfig, WriteBody, WriteRequest, WriteResponse,
};
use crate::types::RedactedUrl;

/// Redirect hops followed before giving up
pub const MAX_REDIRECTS: usize = 10;

/// Headers removed when a redirect leaves the original origin
const CROSS_ORIGIN_STRIP: [&str; 4] = [
    "authorization",
    "x-amz-security-token",
    "x-amz-date",
    "x-amz-content-sha256",
];

/// The largest slice of a write body handed to the connection at once; small enough that
/// progress (and so the stall timer) moves several times per socket buffer
const WRITE_SLICE: usize = 64 * 1024;

/// The shared HTTP client, owned by a [`crate::transport::Transport`]
#[derive(Clone)]
pub(crate) struct HttpClient {
    pub(crate) routes: crate::gcs::Metrics,
    inner: Arc<ClientInner>,
    stall_timeout: Duration,
}

struct ClientInner {
    config: TransportConfig,
    resolver: Resolver,
    /// The client new requests use, replaced once it is older than the max connection age
    current: Mutex<Generation>,
}

/// How a client resolves hosts; every generation shares it, so a pool's rotation carries on
#[derive(Clone)]
enum Resolver {
    /// reqwest's own system resolver
    System,
    /// A custom lookup, one per connection
    Lookup(Arc<LookupResolver>),
    /// The rotating address pool
    Pool(AddrPool),
}

struct Generation {
    client: reqwest::Client,
    born: Instant,
}

impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpClient")
            .field("config", &self.inner.config)
            .finish_non_exhaustive()
    }
}

/// A response with the redacted URL of the hop that produced it
#[derive(Debug)]
pub(crate) struct Response {
    gcs_read: bool,
    pub(crate) inner: reqwest::Response,
    pub(crate) url: RedactedUrl,
}

impl Response {
    pub(crate) fn status(&self) -> StatusCode {
        self.inner.status()
    }

    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.inner
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    }
}

/// Formats a reqwest error and its sources without the URL reqwest would include
pub(crate) fn describe_reqwest(err: reqwest::Error) -> String {
    let err = err.without_url();
    let mut message = err.to_string();
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

impl HttpClient {
    /// Builds the client for `options`, looking hosts up with `lookup` (the system resolver
    /// when `None`)
    pub(crate) fn new(
        options: &TransportConfig,
        lookup: Option<Arc<dyn HostLookup>>,
    ) -> Result<Self> {
        let resolver = match (options.dns, lookup) {
            (DnsMode::System, None) => Resolver::System,
            (DnsMode::System, Some(lookup)) => Resolver::Lookup(Arc::new(LookupResolver(lookup))),
            (DnsMode::Pool(pool), lookup) => Resolver::Pool(AddrPool::new(
                lookup.unwrap_or_else(|| Arc::new(SystemLookup)),
                pool,
            )),
        };
        if options.max_connection_age.is_some_and(|age| age.is_zero()) {
            bail!("the max connection age must be above zero");
        }
        let client = build_client(options, &resolver)?;
        Ok(Self {
            routes: Default::default(),
            inner: Arc::new(ClientInner {
                config: *options,
                resolver,
                current: Mutex::new(Generation {
                    client,
                    born: Instant::now(),
                }),
            }),
            stall_timeout: options.stall_timeout,
        })
    }

    /// The client for a new request: once the current one is older than the max connection
    /// age, a new one with an empty connection pool replaces it, so new requests open fresh
    /// connections (through the resolver, onto fresh addresses) while requests in flight finish
    /// on the old ones, which close as they end
    fn client(&self) -> reqwest::Client {
        let mut current = self
            .inner
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(max_age) = self.inner.config.max_connection_age
            && current.born.elapsed() >= max_age
        {
            // the settings built a client once already, so this fails only on resource
            // exhaustion; keep the working client then and try again after another max age
            if let Ok(client) = build_client(&self.inner.config, &self.inner.resolver) {
                current.client = client;
            }
            current.born = Instant::now();
        }
        current.client.clone()
    }

    /// Puts `peer`, which answered a request to `url`, last in new connections to that host
    /// when the transport pools addresses
    fn penalize(&self, url: &RedactedUrl, peer: Option<SocketAddr>) {
        if let (Resolver::Pool(pool), Some(host), Some(peer)) =
            (&self.inner.resolver, url.expose().host_str(), peer)
        {
            pool.penalize(host, peer);
        }
    }

    /// Sends `method` to `target` with `headers`, following up to [`MAX_REDIRECTS`] redirects
    ///
    /// Auth is applied on every hop to the original origin and never on another one, and
    /// `Authorization`/`x-amz-*` signing headers never leave the origin; see [`check_redirect`]
    /// for the hops refused outright
    ///
    /// A bearer token is fetched once per call; when the original origin answers `401` to a
    /// token that can be refreshed, the request retries once with its replacement, or unsigned
    /// if optional metadata confirms the account no longer exists
    pub(crate) async fn send(
        &self,
        method: Method,
        target: &RemoteObject,
        headers: &HeaderMap,
    ) -> Result<Response, AttemptError> {
        self.send_read(method, target, headers, false).await
    }

    pub(crate) async fn send_gcs(
        &self,
        method: Method,
        target: &RemoteObject,
        headers: &HeaderMap,
    ) -> Result<Response, AttemptError> {
        let data = method == Method::GET;
        self.send_read(method, target, headers, data).await
    }

    async fn send_read(
        &self,
        method: Method,
        target: &RemoteObject,
        headers: &HeaderMap,
        gcs_read: bool,
    ) -> Result<Response, AttemptError> {
        let auth = AttemptAuth::for_request(target.auth()).await?;
        let response = self
            .send_hops(method.clone(), target, headers, &auth, gcs_read)
            .await?;
        if response.status() != StatusCode::UNAUTHORIZED
            || response.url.origin_key() != target.url().origin_key()
        {
            return Ok(response);
        }
        match auth.after_unauthorized().await? {
            Some(refreshed) => {
                drop(response);
                self.send_hops(method, target, headers, &refreshed, gcs_read)
                    .await
            }
            None => Ok(response),
        }
    }

    /// One pass through the redirect chain with `auth` on every hop to the original origin
    async fn send_hops(
        &self,
        method: Method,
        target: &RemoteObject,
        headers: &HeaderMap,
        auth: &AttemptAuth<'_>,
        gcs_read: bool,
    ) -> Result<Response, AttemptError> {
        let origin = target.url().origin_key();
        let mut url = target.url().clone();
        let mut method = method;
        for _ in 0..=MAX_REDIRECTS {
            let same_origin = url.origin_key() == origin;
            let mut hop_headers = headers.clone();
            if target.coding() == StoredCoding::AcceptGzip {
                hop_headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
            }
            if same_origin {
                // a read signs host and its x-amz-* headers only: If-Match on a ranged GET
                // guards against a changed object and, like Range, is not what the request asks
                // the store to do
                let mut signed: HeaderMap = hop_headers
                    .iter()
                    .filter(|(name, _)| name.as_str().starts_with("x-amz-"))
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect();
                apply_auth(auth, &method, &url, &mut signed, PayloadHash::Unsigned)
                    .map_err(AttemptError::Fatal)?;
                hop_headers.extend(signed);
            } else {
                for name in CROSS_ORIGIN_STRIP {
                    hop_headers.remove(name);
                }
            }
            let request = self
                .client()
                .request(method.clone(), url.expose().clone())
                .headers(hop_headers);
            if gcs_read {
                self.routes.start(crate::gcs::GcsRoute::Http, None, false)
            }
            let response = match tokio::time::timeout(self.stall_timeout, request.send()).await {
                Err(_) => {
                    return Err(AttemptError::transient(format!(
                        "no response headers from {url} within {:?}",
                        self.stall_timeout
                    )));
                }
                Ok(Err(err)) => {
                    let fatal = err.is_builder();
                    let reason = format!("request to {url} failed: {}", describe_reqwest(err));
                    return Err(if fatal {
                        AttemptError::Fatal(eyre!(reason))
                    } else {
                        AttemptError::transient(reason)
                    });
                }
                Ok(Ok(response)) => response,
            };
            let status = response.status();
            if status.is_server_error() {
                self.penalize(&url, response.remote_addr());
            }
            if status.is_redirection() && status != StatusCode::NOT_MODIFIED {
                let Some(location) = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|value| value.to_str().ok())
                else {
                    return Ok(Response {
                        inner: response,
                        gcs_read,
                        url,
                    });
                };
                let next = url.expose().join(location).map_err(|err| {
                    AttemptError::fatal(eyre!("bad redirect Location from {url}: {err}"))
                })?;
                let next = RedactedUrl::from_url(next).map_err(AttemptError::Fatal)?;
                check_redirect(target.url(), auth, &url, &next).map_err(AttemptError::Fatal)?;
                url = next;
                if status == StatusCode::SEE_OTHER && method != Method::HEAD {
                    method = Method::GET;
                }
                continue;
            }
            return Ok(Response {
                inner: response,
                gcs_read,
                url,
            });
        }
        Err(AttemptError::fatal(eyre!(
            "more than {MAX_REDIRECTS} redirects from {}",
            target.url()
        )))
    }

    /// Sends one write without following redirects; see
    /// [`crate::transport::Transport::send_write`] for the contract
    ///
    /// A `401` permits one replay with a different token. If replacement fails, the caller
    /// still receives the original write response
    pub(crate) async fn send_write(
        &self,
        request: WriteRequest<'_>,
    ) -> Result<WriteResponse, AttemptError> {
        self.send_upload(request, false).await
    }

    pub(crate) async fn send_upload(
        &self,
        request: WriteRequest<'_>,
        gcs_data: bool,
    ) -> Result<WriteResponse, AttemptError> {
        let WriteRequest {
            method,
            url,
            auth,
            headers,
            body,
            progress,
            response_limit,
        } = request;
        let method = method.as_method();
        if headers.contains_key(HOST) {
            // SigV4 signs the URL's authority, so a different Host would be refused
            return Err(AttemptError::fatal(eyre!(
                "{method} {url}: a write takes its Host from the URL, not from a header"
            )));
        }
        let attempt_auth = AttemptAuth::for_request(auth).await?;
        let parts = WriteParts {
            gcs_data,
            method: &method,
            url,
            headers: &headers,
            body: &body,
            progress: progress.as_ref(),
            response_limit,
        };
        let mut response = self.send_write_once(&parts, &attempt_auth).await?;
        if response.status != StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        match attempt_auth.after_unauthorized().await {
            Ok(Some(refreshed @ AttemptAuth::Bearer { .. })) => {
                self.send_write_once(&parts, &refreshed).await
            }
            Ok(_) => Ok(response),
            Err(error) => {
                response.token_error = Some(error);
                Ok(response)
            }
        }
    }

    /// Sends one write with `auth` and reads its response
    async fn send_write_once(
        &self,
        parts: &WriteParts<'_>,
        auth: &AttemptAuth<'_>,
    ) -> Result<WriteResponse, AttemptError> {
        let WriteParts {
            gcs_data,
            method,
            url,
            headers,
            body,
            progress,
            response_limit,
        } = *parts;
        let mut headers = headers.clone();
        let body = body.clone();
        let progress = progress.cloned();
        let len = body.len();
        headers.remove(TRANSFER_ENCODING);
        headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
        apply_auth(auth, method, url, &mut headers, body.payload()).map_err(AttemptError::Fatal)?;
        if gcs_data {
            self.routes.start(crate::gcs::GcsRoute::Http, None, true)
        }
        let watch = Arc::new(BodyWatch::new(len));
        let counting = CountingBody {
            bytes: body.into_bytes(),
            watch: watch.clone(),
            progress,
        };
        let send = self
            .client()
            .request(method.clone(), url.expose().clone())
            .headers(headers)
            .body(reqwest::Body::wrap(counting))
            .send();
        tokio::pin!(send);
        // whatever happens next, no more of the body goes out once this attempt is over
        let _stop = StopOnDrop(watch.clone());
        let response = loop {
            tokio::select! {
                result = &mut send => break result,
                () = tokio::time::sleep_until(watch.deadline(self.stall_timeout)) => {
                    if Instant::now() < watch.deadline(self.stall_timeout) {
                        continue;
                    }
                    let sent = watch.sent();
                    return Err(AttemptError::transient(if sent < len {
                        format!(
                            "{method} {url}: request body stalled, no bytes accepted for {:?} after {sent} of {len} bytes",
                            self.stall_timeout
                        )
                    } else {
                        format!(
                            "{method} {url}: no response headers within {:?} of sending the {len}-byte body",
                            self.stall_timeout
                        )
                    }));
                }
            }
        };
        let response = match response {
            Ok(response) => response,
            Err(err) => {
                let fatal = err.is_builder();
                let reason = format!("{method} {url} failed: {}", describe_reqwest(err));
                return Err(if fatal {
                    AttemptError::Fatal(eyre!(reason))
                } else {
                    AttemptError::transient(reason)
                });
            }
        };
        let status = response.status();
        if status.is_server_error() {
            self.penalize(url, response.remote_addr());
        }
        // a resumable PUT reports its committed offset with 308, never a redirect to follow
        let incomplete = status == StatusCode::PERMANENT_REDIRECT
            && *method == Method::PUT
            && matches!(auth, AttemptAuth::Bearer { .. })
            && parts.headers.contains_key("content-range");
        if status.is_redirection() && !incomplete {
            return Err(AttemptError::fatal(eyre!(
                "{method} {url} returned {status}; writes never follow redirects"
            )));
        }
        let sent = watch.sent();
        if status.is_success() && sent < len {
            // a success for bytes never sent is no record of the write, so never pass it on
            return Err(AttemptError::fatal(eyre!(
                "{method} {url} returned {status} after only {sent} of {len} body bytes were sent"
            )));
        }
        let headers = response.headers().clone();
        let body = self
            .read_body(
                Response {
                    inner: response,
                    gcs_read: false,
                    url: url.clone(),
                },
                response_limit,
            )
            .await;
        let body = match body {
            Ok(body) => body,
            // an error status is the outcome on its own; its body only adds detail
            Err(_) if !status.is_success() => Bytes::new(),
            Err(err) => return Err(err),
        };
        Ok(WriteResponse {
            status,
            headers,
            body,
            url: url.clone(),
            token_error: None,
        })
    }

    /// Reads the next body chunk, failing transiently if none arrives within the stall timeout
    pub(crate) async fn next_chunk(
        &self,
        response: &mut Response,
    ) -> Result<Option<Bytes>, AttemptError> {
        let result = match tokio::time::timeout(self.stall_timeout, response.inner.chunk()).await {
            Err(_) => Err(AttemptError::transient(format!(
                "body from {} stalled for {:?}",
                response.url, self.stall_timeout
            ))),
            Ok(Err(err)) => Err(AttemptError::transient(format!(
                "reading body from {} failed: {}",
                response.url,
                describe_reqwest(err)
            ))),
            Ok(Ok(chunk)) => Ok(chunk),
        };
        if response.gcs_read
            && response.status().is_success()
            && let Ok(Some(bytes)) = &result
        {
            self.routes
                .read(crate::gcs::GcsRoute::Http, bytes.len() as u64);
        }
        if result.is_err() {
            self.penalize(&response.url, response.inner.remote_addr());
        }
        result
    }

    /// Reads a whole body of at most `limit` bytes
    pub(crate) async fn read_body(
        &self,
        mut response: Response,
        limit: usize,
    ) -> Result<Bytes, AttemptError> {
        let mut body = Vec::new();
        while let Some(chunk) = self.next_chunk(&mut response).await? {
            if body.len() + chunk.len() > limit {
                return Err(AttemptError::fatal(eyre!(
                    "body from {} exceeds {limit} bytes",
                    response.url
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Bytes::from(body))
    }
}

/// Builds one reqwest client for `options` resolving through `resolver`
fn build_client(options: &TransportConfig, resolver: &Resolver) -> Result<reqwest::Client> {
    let builder = reqwest::Client::builder()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(options.connections.get().max(32))
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_keepalive(Duration::from_secs(30))
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(15))
        .user_agent(concat!("blob-beam/", env!("CARGO_PKG_VERSION")));
    let builder = match resolver {
        Resolver::System => builder,
        Resolver::Lookup(lookup) => builder.dns_resolver(lookup.clone()),
        Resolver::Pool(pool) => builder.dns_resolver(Arc::new(pool.clone())),
    };
    let builder = if options.http2 {
        if !cfg!(feature = "http2") {
            bail!("--http2 needs blob-beam built with `--features http2`");
        }
        builder
    } else {
        builder.http1_only()
    };
    builder.build().wrap_err("building the HTTP client")
}

/// When a write body last moved: the stall timer runs from the last slice handed to the
/// connection while bytes remain, then from the final slice while waiting for headers
struct BodyWatch {
    started: Instant,
    len: u64,
    sent: AtomicU64,
    /// Nanoseconds after `started` of the latest progress
    last_progress: AtomicU64,
    /// Set once the attempt is over, so a body hyper is still sending (after an early response,
    /// or a timeout) fails and its connection closes instead of streaming outside the budget
    stopped: AtomicBool,
}

/// Stops a write body when the attempt that sent it ends
struct StopOnDrop(Arc<BodyWatch>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stopped.store(true, Ordering::Release);
    }
}

impl BodyWatch {
    fn new(len: u64) -> Self {
        Self {
            started: Instant::now(),
            len,
            sent: AtomicU64::new(0),
            last_progress: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
        }
    }

    fn record(&self, bytes: usize) {
        let elapsed = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.last_progress.store(elapsed, Ordering::Release);
        self.sent.fetch_add(bytes as u64, Ordering::AcqRel);
    }

    fn sent(&self) -> u64 {
        self.sent.load(Ordering::Acquire).min(self.len)
    }

    fn deadline(&self, timeout: Duration) -> Instant {
        self.started + Duration::from_nanos(self.last_progress.load(Ordering::Acquire)) + timeout
    }
}

/// A write body cut into [`WRITE_SLICE`] slices of one shared buffer (no copies) with an exact
/// length, recording progress as hyper pulls each slice; hyper only pulls when its write
/// buffer has room, so a peer that stops reading stops the progress
struct CountingBody {
    bytes: Bytes,
    watch: Arc<BodyWatch>,
    progress: Option<SendProgress>,
}

impl http_body::Body for CountingBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, std::io::Error>>> {
        let this = self.get_mut();
        if this.bytes.is_empty() {
            return Poll::Ready(None);
        }
        if this.watch.stopped.load(Ordering::Acquire) {
            return Poll::Ready(Some(Err(std::io::Error::other("write attempt ended"))));
        }
        let slice = this.bytes.split_to(this.bytes.len().min(WRITE_SLICE));
        this.watch.record(slice.len());
        if let Some(progress) = &this.progress {
            progress(slice.len() as u64);
        }
        Poll::Ready(Some(Ok(Frame::data(slice))))
    }

    fn is_end_stream(&self) -> bool {
        self.bytes.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.bytes.len() as u64)
    }
}

/// Refuses a redirect from `from` to `to` that would downgrade `https` to `http`, or that would
/// take signature parameters to another origin when the original request carried credentials
/// (a signed query or auth headers), since that hands a still-valid signature to a third party
fn check_redirect(
    original: &RedactedUrl,
    auth: &AttemptAuth<'_>,
    from: &RedactedUrl,
    to: &RedactedUrl,
) -> Result<()> {
    if from.expose().scheme() == "https" && to.expose().scheme() != "https" {
        bail!("{from} redirected to {to}, which would downgrade https to http");
    }
    let credentialed = original.carries_signature() || !matches!(auth, AttemptAuth::None);
    if credentialed && to.origin_key() != original.origin_key() && to.carries_signature() {
        bail!(
            "{from} redirected to another origin, {to}, with signature parameters in the URL; refusing to pass a signature on"
        );
    }
    Ok(())
}

/// A write request's parts, borrowed so a `401` retry can send them again
#[derive(Clone, Copy)]
struct WriteParts<'a> {
    gcs_data: bool,
    method: &'a Method,
    url: &'a RedactedUrl,
    headers: &'a HeaderMap,
    body: &'a WriteBody,
    progress: Option<&'a SendProgress>,
    response_limit: usize,
}

/// A request's auth for one attempt: SigV4 signs each hop, and a bearer token is fetched once
/// so every hop and a `401` retry agree on which token was sent
pub(crate) enum AttemptAuth<'a> {
    /// No auth headers
    None,
    /// SigV4 headers
    SigV4(&'a S3Signer),
    /// `Authorization: Bearer <token>`, from `source`
    Bearer {
        source: &'a BearerAuth,
        token: BearerToken,
    },
}

impl<'a> AttemptAuth<'a> {
    /// Fetches this attempt's token, if `auth` takes one
    pub(crate) async fn for_request(auth: &'a Auth) -> Result<Self, AttemptError> {
        Ok(match auth {
            Auth::None => Self::None,
            Auth::SigV4(signer) => Self::SigV4(signer),
            Auth::Bearer(source) => match source.token().await? {
                Some(token) => Self::Bearer { source, token },
                None => Self::None,
            },
        })
    }

    /// A replacement token after a `401`, or unsigned read access if metadata lost its account
    pub(crate) async fn after_unauthorized(&self) -> Result<Option<Self>, TokenError> {
        let Self::Bearer { source, token } = self else {
            return Ok(None);
        };
        let fresh = match source {
            BearerAuth::Provider(provider) => provider.force_refresh(token).await?,
            BearerAuth::MetadataOrUnsigned(probe) => match probe.replace(token).await? {
                Some(token) => Some(token),
                None => return Ok(Some(Self::None)),
            },
        };
        Ok(match fresh {
            Some(fresh) if fresh != *token => Some(Self::Bearer {
                source,
                token: fresh,
            }),
            Some(_) | None => None,
        })
    }
}

fn apply_auth(
    auth: &AttemptAuth<'_>,
    method: &Method,
    url: &RedactedUrl,
    headers: &mut HeaderMap,
    payload: PayloadHash,
) -> Result<()> {
    match auth {
        AttemptAuth::None => Ok(()),
        AttemptAuth::SigV4(signer) => signer.sign_request(
            method.as_str(),
            url.expose(),
            headers,
            payload,
            &AmzDate::now(),
        ),
        AttemptAuth::Bearer { token, .. } => {
            headers.insert(AUTHORIZATION, token.header_value());
            Ok(())
        }
    }
}

/// Turns an unexpected status into a classified error, reading a short body for S3/GCS error
/// codes and keeping the region hint S3 sends on wrong-region requests
pub(crate) async fn status_error(
    client: &HttpClient,
    response: Response,
    context: &str,
) -> AttemptError {
    read_status_error(client, response, context).await.into()
}

/// The [`StatusError`] of an unexpected response, reading a short body for S3/GCS error codes
pub(crate) async fn read_status_error(
    client: &HttpClient,
    response: Response,
    context: &str,
) -> StatusError {
    let status = response.status();
    let url = response.url.clone();
    let headers = response.inner.headers().clone();
    // a HEAD response has an empty body, so this returns at once
    let body = client
        .read_body(response, 16 * 1024)
        .await
        .unwrap_or_default();
    StatusError::new(
        status,
        &url,
        &headers,
        error_detail(&body),
        context,
        SystemTime::now(),
    )
}

/// Classifies a failed response from its status and headers: `408`, `429` and `5xx` are
/// transient with any `Retry-After`, the rest fatal, and the message names the redacted URL,
/// the already filtered error `detail` and the bucket's region when S3 sends it
pub(crate) fn failure(
    status: StatusCode,
    url: &RedactedUrl,
    headers: &HeaderMap,
    detail: Option<String>,
    context: &str,
    now: SystemTime,
) -> AttemptError {
    StatusError::new(status, url, headers, detail, context, now).into()
}

/// Pulls `Code` and `Message` out of an S3/GCS XML error body; never echoes anything else, since
/// `SignatureDoesNotMatch` bodies carry the string to sign. A `Code` outside
/// `[A-Za-z0-9._-]` is dropped, and so is a `Message` that could quote a URL, query or signature
fn error_detail(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let field = |tag: &str| {
        let start = text.find(&format!("<{tag}>"))? + tag.len() + 2;
        let end = start + text[start..].find(&format!("</{tag}>"))?;
        Some(&text[start..end])
    };
    let code = field("Code").filter(|code| {
        !code.is_empty()
            && code.len() <= 64
            && code
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    })?;
    let message = field("Message").filter(|message| {
        let lower = message.to_ascii_lowercase();
        !["://", "?", "signature=", "x-amz-", "x-goog-"]
            .iter()
            .any(|marker| lower.contains(marker))
    });
    Some(match message {
        Some(message) => {
            let message: String = message
                .chars()
                .filter(|ch| !ch.is_control())
                .take(300)
                .collect();
            format!("{code}: {message}")
        }
        None => code.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_detail_keeps_code_and_message_only() {
        let body = b"<Error><Code>SignatureDoesNotMatch</Code><Message>nope</Message><StringToSign>SECRET</StringToSign></Error>";
        assert_eq!(
            error_detail(body).as_deref(),
            Some("SignatureDoesNotMatch: nope")
        );
        assert_eq!(error_detail(b"plain"), None);
        // a code with odd characters is dropped with its message
        assert_eq!(
            error_detail(b"<Error><Code>Bad Code<x></Code><Message>m</Message></Error>"),
            None
        );
        // a message that could quote a URL or signature is dropped, the code kept
        for message in [
            "see https://h/p",
            "bad query a=b?c",
            "Signature=SECRET was wrong",
            "X-Amz-Credential=AKIA mismatched",
            "x-goog-signature mismatch",
        ] {
            let body =
                format!("<Error><Code>AccessDenied</Code><Message>{message}</Message></Error>");
            assert_eq!(
                error_detail(body.as_bytes()).as_deref(),
                Some("AccessDenied"),
                "{message}"
            );
        }
    }

    #[test]
    fn redirects_never_downgrade_or_pass_signatures_on() {
        let url = |raw: &str| RedactedUrl::parse(raw).unwrap();
        let redirect = |original: &RedactedUrl, to: &str| {
            check_redirect(original, &AttemptAuth::None, original, &url(to))
        };
        let plain = url("https://a.example/x");
        assert!(redirect(&plain, "http://a.example/x").is_err());
        assert!(redirect(&plain, "https://b.example/x?Signature=s").is_ok());

        let signed = url("https://a.example/x?Policy=p&Signature=s&Key-Pair-Id=k");
        assert!(redirect(&signed, "https://b.example/x?Policy=p&Signature=s").is_err());
        // the same origin, or another one without the signature, is fine
        assert!(redirect(&signed, "https://a.example/y?Signature=s").is_ok());
        assert!(redirect(&signed, "https://b.example/x").is_ok());
        let http_signed = url("http://a.example/x?X-Amz-Signature=s");
        assert!(redirect(&http_signed, "http://b.example/x?x-amz-signature=s").is_err());
        assert!(redirect(&http_signed, "http://a.example/z").is_ok());
    }
}
