//! Cloud Storage object identity, version selection and transport selection

#[cfg(feature = "gcs-grpc")]
pub(crate) mod direct;
#[cfg(feature = "gcs-grpc")]
pub(crate) mod grpc;
pub(crate) mod http;
pub(crate) mod listing;
mod types;

pub use types::{
    GcsBucketName, GcsBucketTarget, GcsKey, GcsObjectTarget, GcsPrefix, GcsPrefixUrl, GcsSelection,
    GcsSnapshot, Generation,
};

/// Requested Cloud Storage transport
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub enum GcsTransportMode {
    /// Select a supported route
    #[default]
    Auto,
    /// Require gRPC support
    Grpc,
    /// Require DirectPath with ALTS for Storage RPCs
    GrpcDirectPath,
    /// Require gRPC over TLS
    GrpcTls,
    /// Require gRPC over TLS with bidirectional range reads
    GrpcBidi,
    /// Require HTTP
    Http,
}

impl std::str::FromStr for GcsTransportMode {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> eyre::Result<Self> {
        match raw {
            "auto" => Ok(Self::Auto),
            "grpc" => Ok(Self::Grpc),
            "grpc-direct" | "grpc-directpath" => Ok(Self::GrpcDirectPath),
            "grpc-tls" => Ok(Self::GrpcTls),
            "grpc-bidi" => Ok(Self::GrpcBidi),
            "http" => Ok(Self::Http),
            _ => eyre::bail!("expected auto, http, grpc, grpc-direct, grpc-tls or grpc-bidi"),
        }
    }
}

impl GcsTransportMode {
    pub(crate) fn grpc(self) -> bool {
        !matches!(self, Self::Auto | Self::Http)
    }

    pub(crate) fn uses_grpc(self, provider: Option<&crate::gcs_auth::GcsTokenProvider>) -> bool {
        self.grpc()
            || (self == Self::Auto
                && cfg!(all(feature = "gcs-grpc", target_os = "linux"))
                && provider.is_some_and(crate::gcs_auth::GcsTokenProvider::is_default_gce))
    }

    pub(crate) fn require_http(self) -> eyre::Result<()> {
        if self.grpc() {
            return Err(HttpOnlyAdministration.into());
        }
        Ok(())
    }

    pub(crate) fn supported(self) -> eyre::Result<()> {
        if self.grpc() && !cfg!(feature = "gcs-grpc") {
            eyre::bail!(
                "GCS gRPC support is unavailable in this build, use --gcs-transport http or build with --features gcs-grpc"
            );
        }
        Ok(())
    }
}

/// XML multipart administration requires an HTTP-capable transport
#[derive(Debug)]
pub struct HttpOnlyAdministration;

impl std::fmt::Display for HttpOnlyAdministration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GCS multipart administration requires --gcs-transport http")
    }
}
impl std::error::Error for HttpOnlyAdministration {}

/// An S3 multipart administration request for Cloud Storage
#[derive(Debug)]
pub struct UnsupportedGcsWrite;

impl std::fmt::Display for UnsupportedGcsWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("multipart upload administration requires an s3:// target")
    }
}

impl std::error::Error for UnsupportedGcsWrite {}

/// The actual route for a Cloud Storage request
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GcsRoute {
    /// Cloud Storage XML or JSON API
    Http,
    /// Storage gRPC over TLS
    GrpcTls,
    /// Storage gRPC over DirectPath
    DirectPathAlts,
}

/// The authenticated backend network of a DirectPath data call
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectPathPeer {
    /// The Google IPv4 range 34.126.0.0/18
    Ipv4,
    /// The Google IPv6 range 2001:4860:8040::/42
    Ipv6,
}

/// Object data attempts and bytes, including retries and partial transfers
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct GcsRouteCounters {
    /// Object read requests dispatched
    pub read_rpcs: u64,
    /// Object write requests dispatched
    pub write_rpcs: u64,
    /// Object bytes received
    pub read_bytes: u64,
    /// Object bytes handed to the transport
    pub write_bytes: u64,
}

/// A consistent snapshot for a transport and all its clones
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct GcsRoutes {
    /// DirectPath data only
    pub direct_path_alts: GcsRouteCounters,
    /// Storage gRPC over TLS
    pub grpc_tls: GcsRouteCounters,
    /// XML and JSON object data
    pub http: GcsRouteCounters,
    /// Most recently dispatched data request
    pub last_route: Option<GcsRoute>,
    /// Most recent DirectPath data peer, if any
    pub last_direct_peer: Option<DirectPathPeer>,
    /// ADS streams started
    pub ads_streams: u64,
    /// Route lookups attempted
    pub rls_requests: u64,
    /// New backend connections attempted
    pub alts_dials: u64,
    /// Record protocol accepted by the most recent ALTS connection
    pub alts_record: Option<&'static str>,
    /// Storage calls sent with a transport-bound metadata token
    pub bound_calls: u64,
}

impl GcsRoutes {
    fn counters(&mut self, route: GcsRoute) -> &mut GcsRouteCounters {
        match route {
            GcsRoute::Http => &mut self.http,
            GcsRoute::GrpcTls => &mut self.grpc_tls,
            GcsRoute::DirectPathAlts => &mut self.direct_path_alts,
        }
    }
}

#[derive(Clone, Default, Debug)]
pub(crate) struct Metrics(std::sync::Arc<std::sync::Mutex<GcsRoutes>>);

impl Metrics {
    fn update(&self) -> std::sync::MutexGuard<'_, GcsRoutes> {
        self.0.lock().expect("route counters")
    }
    pub(crate) fn snapshot(&self) -> GcsRoutes {
        *self.update()
    }
    pub(crate) fn read(&self, route: GcsRoute, n: u64) {
        self.update().counters(route).read_bytes += n
    }
    pub(crate) fn write(&self, route: GcsRoute, n: u64) {
        self.update().counters(route).write_bytes += n
    }
    pub(crate) fn start(&self, route: GcsRoute, peer: Option<DirectPathPeer>, write: bool) {
        let mut s = self.update();
        s.last_route = Some(route);
        if peer.is_some() {
            s.last_direct_peer = peer
        }
        let counts = s.counters(route);
        if write {
            counts.write_rpcs += 1
        } else {
            counts.read_rpcs += 1
        }
    }
}

#[cfg(feature = "gcs-grpc")]
impl Metrics {
    fn lookup(&self) {
        self.update().rls_requests += 1
    }
    fn discovery(&self) {
        self.update().ads_streams += 1
    }
    fn dial(&self) {
        self.update().alts_dials += 1
    }
}
