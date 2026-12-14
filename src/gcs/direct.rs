//! Private DirectPath admission and authenticated transport

// only static labels, protocol enums and status codes belong in discovery diagnostics
macro_rules! diagnostic {
    ($($arg:tt)*) => { log::debug!(target: "blob_beam::directpath", $($arg)*) };
}

mod ads;
mod alts;
mod connector;
mod picker;
mod record;
mod rls;

use super::grpc::wire::handshaker;

use super::{DirectPathPeer, GcsBucketName, Metrics};
use crate::gcs_auth::alts::{AltsBound, DefaultGce, Field, ReacquireTls};
use crate::source::BearerToken;
use alts::AltsHandshakeConfig;
use connector::AltsConnector;
use futures::future::BoxFuture;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Mutex, OnceCell};
use tokio::time::{Instant, timeout};
use tonic::body::Body;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tower_service::Service;

fn peer_class(peer: SocketAddr) -> Option<DirectPathPeer> {
    if peer.port() == 0 {
        return None;
    }
    match peer.ip() {
        IpAddr::V4(ip) if matches!(ip.octets(), [34, 126, 0..64, _]) => Some(DirectPathPeer::Ipv4),
        IpAddr::V6(ip) if matches!(ip.segments(), [0x2001, 0x4860, 0x8040..0x8080, ..]) => {
            Some(DirectPathPeer::Ipv6)
        }
        _ => None,
    }
}

fn tls(url: &'static str) -> Channel {
    Endpoint::from_static(url)
        .tls_config(ClientTlsConfig::new().with_webpki_roots())
        .expect("fixed TLS endpoint")
        .connect_lazy()
}

#[derive(Clone)]
struct Control {
    ads: Channel,
    rls: Channel,
    provider: DefaultGce,
    metrics: Metrics,
    ipv6: bool,
    channels: usize,
}

impl Control {
    async fn request<T>(&self, msg: T) -> Option<tonic::Request<T>> {
        let token = self.provider.token().await.ok()?;
        Self::authorized(msg, &token)
    }

    fn authorized<T>(msg: T, token: &BearerToken) -> Option<tonic::Request<T>> {
        let mut req = tonic::Request::new(msg);
        let value = token.header_value();
        let mut auth = tonic::metadata::MetadataValue::try_from(value.as_bytes()).ok()?;
        auth.set_sensitive(true);
        req.metadata_mut().insert("authorization", auth);
        Some(req)
    }

    async fn region(&self, bucket: &GcsBucketName) -> Option<String> {
        use super::grpc::{
            bucket_name, params, path, route,
            wire::storage::{Bucket, GetBucketRequest},
        };
        let name = bucket_name(bucket);
        let mut token = self.provider.token().await.ok()?;
        let mut refreshed = false;
        loop {
            let mut req = Self::authorized(GetBucketRequest { name: name.clone() }, &token)?;
            route(&mut req, &params(bucket, false, None));
            let mut grpc = tonic::client::Grpc::new(self.rls.clone());
            grpc.ready().await.ok()?;
            let reply: Result<tonic::Response<Bucket>, tonic::Status> = grpc
                .unary(req, path("GetBucket"), tonic_prost::ProstCodec::default())
                .await;
            match reply {
                Ok(reply) => {
                    let reply = reply.into_inner();
                    return (reply.name == name && !reply.location.is_empty())
                        .then_some(reply.location);
                }
                Err(s) if s.code() == tonic::Code::Unauthenticated && !refreshed => {
                    token = self.provider.refresh(&token).await.ok()?;
                    refreshed = true;
                }
                Err(s) => {
                    diagnostic!("region {}", s.code() as i32);
                    return None;
                }
            }
        }
    }
}

struct Live {
    discovery: OnceLock<ads::Discovery>,
    eligible: DirectPathEligibility,
}

struct Connection {
    opened: Instant,
    channel: OnceCell<Channel>,
}

const BACKOFF: Duration = Duration::from_secs(30);

#[derive(Default)]
enum Availability {
    #[default]
    Cold,
    Ready(Instant),
    TlsOnly(Instant),
}

#[derive(Default)]
struct BucketRoute {
    location: OnceCell<String>,
    availability: std::sync::Mutex<Availability>,
}

impl BucketRoute {
    fn available(&self, now: Instant) -> bool {
        !matches!(*self.availability.lock().expect("route"), Availability::TlsOnly(until) if until > now)
    }

    fn backoff(&self, started: Instant) {
        let mut state = self.availability.lock().expect("route");
        // a slow discovery attempt must not override a newer successful selection
        if !matches!(*state, Availability::Ready(at) if at > started) {
            *state = Availability::TlsOnly(Instant::now() + BACKOFF);
        }
    }
}

pub(crate) struct Router {
    control: Control,
    live: OnceCell<Live>,
    regions: Mutex<std::collections::HashMap<GcsBucketName, (Instant, Arc<BucketRoute>)>>,
    connections: Mutex<std::collections::HashMap<SocketAddr, Arc<Connection>>>,
    max_age: Option<Duration>,
}

pub(crate) struct Selected {
    pub payload: Payload,
    pub backend: Backend,
}

pub(crate) struct Backend {
    pick: ads::Pick,
    route: Arc<BucketRoute>,
    bound: AltsBound,
    token: BearerToken,
}

impl Backend {
    pub fn current(&self) -> bool {
        self.pick.current()
    }
    pub fn class(&self) -> DirectPathPeer {
        peer_class(self.pick.peer.addr).expect("validated backend")
    }
    pub fn failed(&self, code: tonic::Code) {
        if code == tonic::Code::Unauthenticated {
            self.bound.invalidate(&self.token);
            self.route.backoff(Instant::now());
        } else {
            self.pick.peer.failed()
        }
    }
    pub fn report(&self, trailers: &tonic::metadata::MetadataMap) {
        self.pick.peer.report(trailers)
    }
}

impl Router {
    pub(crate) fn new(
        provider: DefaultGce,
        metrics: Metrics,
        max_age: Option<Duration>,
        channels: usize,
    ) -> Self {
        Self {
            control: Control {
                provider,
                metrics,
                ipv6: false,
                channels: channels.max(1),
                ads: tls("https://directpath-pa.googleapis.com:443"),
                rls: tls("https://storage.googleapis.com:443"),
            },
            live: OnceCell::new(),
            regions: Mutex::default(),
            connections: Mutex::default(),
            max_age,
        }
    }

    async fn bucket_route(&self, bucket: &GcsBucketName) -> Arc<BucketRoute> {
        let mut regions = self.regions.lock().await;
        let now = Instant::now();
        regions.retain(|_, (deadline, _)| *deadline > now);
        regions
            .entry(bucket.clone())
            .or_insert_with(|| (now + Duration::from_secs(300), Arc::default()))
            .1
            .clone()
    }

    async fn local(
        &self,
        bucket: &GcsBucketName,
        location: &OnceCell<String>,
    ) -> Result<Option<(&Live, &ads::Discovery)>, ()> {
        let region = location
            .get_or_try_init(|| async {
                let region = self.control.region(bucket).await;
                diagnostic!("location {}", region.is_some());
                region.ok_or(())
            })
            .await?;
        let live = self
            .live
            .get_or_try_init(|| async {
                let eligible = DirectPathEligibility::check(Some(self.control.provider.clone()))
                    .await
                    .inspect_err(|e| diagnostic!("admission {e:?}"))
                    .map_err(|_| ())?;
                diagnostic!("eligible");
                Ok::<_, ()>(Live {
                    discovery: OnceLock::new(),
                    eligible,
                })
            })
            .await?;
        if !live.eligible.serves(region) {
            return Ok(None);
        }
        let discovery = live.discovery.get_or_init(|| {
            let mut control = self.control.clone();
            control.ipv6 = live.eligible.ipv6;
            ads::Discovery::start(control, live.eligible.zone.clone())
        });
        Ok(Some((live, discovery)))
    }

    async fn connection(&self, live: &Live, peer: &picker::Peer) -> Option<Channel> {
        let slot = {
            let mut slots = self.connections.lock().await;
            if let Some(age) = self.max_age {
                slots.retain(|_, s| s.opened.elapsed() < age)
            }
            if slots.len() >= self.control.channels
                && !slots.contains_key(&peer.addr)
                && let Some(old) = slots
                    .iter()
                    .min_by_key(|(_, s)| s.opened)
                    .map(|(addr, _)| *addr)
            {
                slots.remove(&old);
            }
            slots
                .entry(peer.addr)
                .or_insert_with(|| {
                    Arc::new(Connection {
                        opened: Instant::now(),
                        channel: OnceCell::new(),
                    })
                })
                .clone()
        };
        slot.channel
            .get_or_try_init(|| async {
                self.control.metrics.dial();
                live.eligible.connect(peer.addr).await.map(|alts| {
                    self.control.metrics.update().alts_record = Some(alts::PROTOCOL);
                    alts.channel
                })
            })
            .await
            .ok()
            .cloned()
    }

    pub(crate) async fn select(
        &self,
        bucket: &GcsBucketName,
        method: &str,
        params: &str,
        strict: bool,
    ) -> Option<Selected> {
        let wait = Duration::from_secs(if strict { 12 } else { 2 });
        let route = self.bucket_route(bucket).await;
        let started = Instant::now();
        if !strict && !route.available(started) {
            return None;
        }
        let result = timeout(wait, async {
            let Some((live, discovery)) = self.local(bucket, &route.location).await? else {
                return Ok(None);
            };
            for _ in 0..2 {
                let Some(pick) = discovery.pick(method, params).await else {
                    return Ok(None);
                };
                let Some(channel) = self.connection(live, &pick.peer).await else {
                    pick.peer.failed();
                    continue;
                };
                let (payload, token) = AltsChannel {
                    channel,
                    bound: &live.eligible.bound,
                }
                .prepare_with_token(pick.header.clone(), self.control.metrics.clone())
                .await
                .inspect_err(|_| diagnostic!("bound refused"))
                .map_err(|_| ())?;
                if !pick.current() {
                    continue;
                }
                return Ok(Some(Selected {
                    payload,
                    backend: Backend {
                        pick,
                        route: route.clone(),
                        bound: live.eligible.bound.clone(),
                        token,
                    },
                }));
            }
            Err::<_, ()>(())
        })
        .await;
        match result {
            Ok(Ok(selected)) => {
                if selected.is_some() {
                    let now = Instant::now();
                    let mut state = route.availability.lock().expect("route");
                    if !matches!(*state, Availability::TlsOnly(until) if until > now) {
                        *state = Availability::Ready(now);
                    }
                }
                selected
            }
            _ => {
                if !strict {
                    route.backoff(started);
                }
                None
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ineligible {
    Credentials,
    Host,
    Bootstrap,
    Metadata,
    Universe,
}

pub(crate) struct DirectPathEligibility {
    pub(crate) zone: String,
    pub(crate) ipv6: bool,
    bound: AltsBound,
}

impl DirectPathEligibility {
    fn serves(&self, region: &str) -> bool {
        self.zone
            .rsplit_once('-')
            .is_some_and(|(local, _)| local.eq_ignore_ascii_case(region))
    }

    pub(crate) async fn check(provider: Option<DefaultGce>) -> Result<Self, Ineligible> {
        if !cfg!(target_os = "linux") {
            return Err(Ineligible::Host);
        }
        let product = tokio::fs::read_to_string("/sys/class/dmi/id/product_name")
            .await
            .map_err(|_| Ineligible::Host)?;
        Self::admit(provider, &product, |key| {
            std::env::var_os(key).map(|v| v.to_string_lossy().into_owned())
        })
        .await
    }

    async fn admit(
        provider: Option<DefaultGce>,
        product: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, Ineligible> {
        let source = provider.ok_or(Ineligible::Credentials)?;
        if env("GCE_METADATA_HOST").is_some()
            || !matches!(product.trim(), "Google" | "Google Compute Engine")
        {
            return Err(Ineligible::Host);
        }
        if env("GRPC_XDS_BOOTSTRAP").is_some() || env("GRPC_XDS_BOOTSTRAP_CONFIG").is_some() {
            return Err(Ineligible::Bootstrap);
        }
        if env("GOOGLE_CLOUD_UNIVERSE_DOMAIN").is_some_and(|value| value != "googleapis.com") {
            return Err(Ineligible::Universe);
        }
        let (universe, zone, addresses) = tokio::try_join!(
            source.metadata(Field::Universe),
            source.metadata(Field::Zone),
            source.metadata(Field::Ipv6)
        )
        .map_err(|_| Ineligible::Metadata)?;
        if !matches!(universe.trim(), "" | "googleapis.com") {
            return Err(Ineligible::Universe);
        }
        let ["projects", project, "zones", name] =
            *zone.trim().split('/').collect::<Vec<_>>().as_slice()
        else {
            return Err(Ineligible::Metadata);
        };
        if project.is_empty()
            || !name.rsplit_once('-').is_some_and(|(prefix, suffix)| {
                !prefix.is_empty() && suffix.len() == 1 && suffix.as_bytes()[0].is_ascii_lowercase()
            })
        {
            return Err(Ineligible::Metadata);
        }
        Ok(Self {
            zone: name.to_owned(),
            ipv6: addresses
                .split_whitespace()
                .any(|addr| addr.parse::<Ipv6Addr>().is_ok()),
            bound: source.bound(),
        })
    }

    async fn connect(&self, peer: SocketAddr) -> Result<AltsChannel<'_>, ReacquireTls> {
        peer_class(peer).ok_or(ReacquireTls)?;
        if peer.is_ipv6() && !self.ipv6 {
            return Err(ReacquireTls);
        }
        let config = AltsHandshakeConfig::new(None).map_err(|_| ReacquireTls)?;
        self.dial(peer, config).await
    }

    async fn dial(
        &self,
        peer: SocketAddr,
        config: AltsHandshakeConfig,
    ) -> Result<AltsChannel<'_>, ReacquireTls> {
        let channel = AltsConnector::connect(peer, config)
            .await
            .map_err(|_| ReacquireTls)?;
        Ok(AltsChannel {
            channel,
            bound: &self.bound,
        })
    }
}

pub(crate) struct AltsChannel<'a> {
    channel: Channel,
    bound: &'a AltsBound,
}

// a prepared service can send exactly one storage RPC with its own bound token
pub(crate) struct Payload {
    channel: Channel,
    credentials: Credentials,
}
enum Credentials {
    Tls,
    Direct {
        authorization: Option<http::HeaderValue>,
        metrics: Metrics,
        header: Option<http::HeaderValue>,
    },
}

impl AltsChannel<'_> {
    pub(super) async fn prepare_with_token(
        &self,
        header: Option<http::HeaderValue>,
        metrics: Metrics,
    ) -> Result<(Payload, BearerToken), ReacquireTls> {
        let token = self.bound.token().await?;
        let payload = Payload {
            channel: self.channel.clone(),
            credentials: Credentials::Direct {
                authorization: Some(token.header_value()),
                header,
                metrics,
            },
        };
        Ok((payload, token))
    }

    #[cfg(test)]
    pub(super) async fn prepare(
        &self,
        header: Option<http::HeaderValue>,
        metrics: Metrics,
    ) -> Result<Payload, ReacquireTls> {
        self.prepare_with_token(header, metrics)
            .await
            .map(|(payload, _)| payload)
    }
}

impl Payload {
    pub(super) fn tls(channel: Channel) -> Self {
        Self {
            channel,
            credentials: Credentials::Tls,
        }
    }
}

impl Service<http::Request<Body>> for Payload {
    type Response = http::Response<Body>;
    type Error = std::io::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx).map_err(std::io::Error::other)
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        if let Credentials::Direct {
            metrics,
            authorization,
            header,
        } = &mut self.credentials
        {
            let Some(value) = authorization.take().filter(|_| {
                request
                    .uri()
                    .path()
                    .starts_with("/google.storage.v2.Storage/")
            }) else {
                return Box::pin(async { Err(std::io::Error::other("invalid ALTS payload RPC")) });
            };
            request
                .headers_mut()
                .insert(http::header::AUTHORIZATION, value);
            metrics.update().bound_calls += 1;
            diagnostic!("bound sent");
            if let Some(data) = header.take() {
                request.headers_mut().insert("x-google-rls-data", data);
            }
        }
        let response = self.channel.call(request);
        Box::pin(async move { response.await.map_err(std::io::Error::other) })
    }
}

#[cfg(test)]
#[path = "../../tests/e2e/gcs_alts_mock.rs"]
mod test_support;

#[cfg(test)]
mod tests {
    include!("../../tests/e2e/gcs_direct_mock.rs");
    use super::{DirectPathEligibility, Ineligible, ReacquireTls, alts, test_support as mock};
    use crate::TransportConfig;
    use crate::gcs::grpc::Pool;
    use crate::gcs_auth::alts::DefaultGce;
    use crate::gcs_auth::{
        CredentialsFile, GcsTokenProvider, MetadataServer, alts::test_support::attached,
    };
    use crate::source::BearerToken;
    use http::uri::PathAndQuery;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tonic::Request;
    use tonic_prost::ProstCodec;

    const TOKEN: &str = "/computeMetadata/v1/instance/service-accounts/default/token";

    async fn identity(bound_ok: bool, flavor: &str) -> (GcsTokenProvider, Arc<Mutex<Vec<String>>>) {
        instance(bound_ok, flavor, false).await
    }

    async fn instance(
        bound_ok: bool,
        flavor: &str,
        defaults: bool,
    ) -> (GcsTokenProvider, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let probe = attached(listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = requests.clone();
        let flavor = flavor.to_owned();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains("metadata-flavor: google")
                );
                let path = request.split_whitespace().nth(1).unwrap();
                log.lock().unwrap().push(path.to_string());
                if defaults && (path.ends_with("/universe-domain") || path.ends_with("/ipv6s")) {
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nMetadata-Flavor: Google\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                    continue;
                }
                let body = match path {
                    TOKEN if log.lock().unwrap().iter().filter(|p| *p == TOKEN).count() > 1 => {
                        r#"{"access_token":"replacement","expires_in":3600,"token_type":"Bearer"}"#
                    }
                    TOKEN => {
                        r#"{"access_token":"ordinary","expires_in":3600,"token_type":"Bearer"}"#
                    }
                    "/computeMetadata/v1/instance/service-accounts/default/token?transport=alts"
                        if bound_ok =>
                    {
                        r#"{"access_token":"bound","expires_in":3600,"token_type":"Bearer"}"#
                    }
                    "/computeMetadata/v1/instance/service-accounts/default/token?transport=alts" => {
                        "sensitive error"
                    }
                    "/computeMetadata/v1/universe/universe-domain" => "googleapis.com",
                    "/computeMetadata/v1/instance/zone" => "projects/123/zones/us-central1-a\n",
                    "/computeMetadata/v1/instance/network-interfaces/0/ipv6s" => "2001:db8::1\n",
                    _ => panic!("unknown metadata request"),
                };
                let header = if path == TOKEN { "Google" } else { &flavor };
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nMetadata-Flavor: {header}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        (probe.provider().await.unwrap().unwrap(), requests)
    }

    #[tokio::test]
    async fn missing_universe_and_ipv6_use_gce_defaults() {
        let (provider, _) = instance(true, "Google", true).await;
        let eligible =
            DirectPathEligibility::admit(DefaultGce::selected(&provider), "Google", |_| None)
                .await
                .unwrap();
        assert_eq!(eligible.zone, "us-central1-a");
        assert!(!eligible.ipv6);
    }

    #[tokio::test]
    async fn require_default_identity_and_trusted_locality() {
        let user = serde_json::json!({"type":"authorized_user","client_id":"id","client_secret":"secret","refresh_token":"refresh"});
        let service = serde_json::json!({"type":"service_account","client_email":"sa@example.test","private_key":include_str!("../../tests/fixtures/cf-test-pkcs8.pem")});
        let file = |json: serde_json::Value| {
            GcsTokenProvider::from_credentials(
                CredentialsFile::from_json(&json.to_string()).unwrap(),
            )
            .unwrap()
        };
        for provider in [
            None,
            Some(GcsTokenProvider::static_token(
                BearerToken::parse("static").unwrap(),
            )),
            Some(GcsTokenProvider::metadata(MetadataServer::default()).unwrap()),
            Some(file(user)),
            Some(file(service)),
        ] {
            assert_eq!(
                DirectPathEligibility::admit(
                    provider.as_ref().and_then(DefaultGce::selected),
                    "Google",
                    |_| None
                )
                .await
                .err(),
                Some(Ineligible::Credentials)
            );
        }
        let (provider, requests) = identity(true, "Google").await;
        for (product, key, value, expected) in [
            ("Other", "", "", Ineligible::Host),
            (
                "Google",
                "GCE_METADATA_HOST",
                "metadata.google.internal",
                Ineligible::Host,
            ),
            (
                "Google",
                "GRPC_XDS_BOOTSTRAP",
                "path",
                Ineligible::Bootstrap,
            ),
            (
                "Google",
                "GRPC_XDS_BOOTSTRAP_CONFIG",
                "{}",
                Ineligible::Bootstrap,
            ),
            (
                "Google",
                "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
                "other",
                Ineligible::Universe,
            ),
        ] {
            assert_eq!(
                DirectPathEligibility::admit(DefaultGce::selected(&provider), product, |k| (k
                    == key)
                    .then(|| value.to_owned()))
                .await
                .err(),
                Some(expected)
            );
        }
        assert_eq!(requests.lock().unwrap().as_slice(), [TOKEN]);
        let admitted =
            DirectPathEligibility::admit(DefaultGce::selected(&provider), "Google", |_| None)
                .await
                .unwrap();
        assert!(!admitted.serves("us-central2"));
        assert!(!admitted.serves("US"));
        assert!(admitted.serves("US-CENTRAL1"));
        let (impostor, _) = identity(true, "other").await;
        assert_eq!(
            DirectPathEligibility::admit(DefaultGce::selected(&impostor), "Google", |_| None)
                .await
                .err(),
            Some(Ineligible::Metadata)
        );
    }

    #[tokio::test]
    async fn alts_pool_binds_only_payload_calls_and_fails_before_dispatch() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let pool = Pool::with_metrics(
                Default::default(),
                &TransportConfig {
                    connections: 1.try_into().unwrap(),
                    ..Default::default()
                },
                None,
            );
            let acquire = async |channel: &super::AltsChannel<'_>| {
                let grpc =
                    tonic::client::Grpc::new(channel.prepare(None, Default::default()).await?);
                Ok::<_, ReacquireTls>((grpc, pool.data_permit().await))
            };
            let mut occupied = None;
            for allowed in [true, false] {
                let (provider, log) = identity(allowed, "Google").await;
                let eligible = DirectPathEligibility::admit(
                    DefaultGce::selected(&provider),
                    "Google Compute Engine\n",
                    |_| None,
                )
                .await
                .unwrap();
                assert_eq!(eligible.zone, "us-central1-a");
                assert!(eligible.ipv6);
                let (local, peer, mut calls) = mock::start().await;
                assert_eq!(eligible.connect(peer).await.err(), Some(ReacquireTls));
                let config = alts::test_support::local(local, mock::ACCOUNT);
                let channel = eligible.dial(peer, config).await.unwrap();
                if allowed {
                    for _ in 0..2 {
                        let (mut grpc, _permit) = acquire(&channel).await.unwrap();
                        grpc.ready().await.unwrap();
                        let mut request = Request::new(mock::GetObject {
                            name: "x".repeat(9000),
                        });
                        request
                            .metadata_mut()
                            .insert("authorization", "Bearer ordinary".parse().unwrap());
                        let object: mock::Object = grpc
                            .unary(
                                request,
                                PathAndQuery::from_static(mock::PATH),
                                ProstCodec::default(),
                            )
                            .await
                            .unwrap()
                            .into_inner();
                        assert_eq!(object.name, "x".repeat(9000));
                        assert_eq!(calls.recv().await, Some(()));
                    }
                    occupied = Some(acquire(&channel).await.unwrap().1);
                } else {
                    // a failed token request must not queue behind the only data permit
                    let result =
                        tokio::time::timeout(Duration::from_secs(1), acquire(&channel)).await;
                    assert_eq!(
                        result.expect("blocked on data capacity").err(),
                        Some(ReacquireTls)
                    );
                    assert!(calls.try_recv().is_err());
                }
                assert_eq!(provider.token().await.unwrap().expose(), "ordinary");
                let paths = log.lock().unwrap();
                assert_eq!(paths.iter().filter(|p| *p == TOKEN).count(), 1);
                assert_eq!(
                    paths
                        .iter()
                        .filter(|p| p.ends_with("?transport=alts"))
                        .count(),
                    1
                );
            }
            drop(occupied);
        })
        .await
        .unwrap();
    }
}
