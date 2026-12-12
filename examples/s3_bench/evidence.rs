//! Evidence shared by the transfer driver and the sample reader

use blob_beam::gcs::{DirectPathPeer, GcsRoute, GcsRouteCounters, GcsRoutes, GcsTransportMode};
use eyre::{Result, bail, ensure};
use serde::{Deserialize, Serialize};

/// Direction of the object payload
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Flow {
    /// Bytes accepted for storage
    Upload,
    /// Bytes returned from storage
    Download,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Route {
    Http,
    GrpcTls,
    DirectPathAlts,
}

impl From<GcsRoute> for Route {
    fn from(route: GcsRoute) -> Self {
        match route {
            GcsRoute::Http => Self::Http,
            GcsRoute::GrpcTls => Self::GrpcTls,
            GcsRoute::DirectPathAlts => Self::DirectPathAlts,
        }
    }
}

/// The transport's data attempts, with control calls kept separate
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    generations: String,
    flow: Flow,
    route: Route,
    rpcs: u64,
    payload_bytes: u64,
    retry_bytes: u64,
    peer: Option<String>,
    alts_record: Option<String>,
    ads_streams: u64,
    rls_requests: u64,
    alts_dials: u64,
    bound_calls: u64,
}

impl Evidence {
    /// Reject mixed routes, wrong-direction traffic and unsupported DirectPath claims
    pub fn capture(
        mode: GcsTransportMode,
        flow: Flow,
        routes: GcsRoutes,
        generations: String,
        bytes: u64,
        transferred: u64,
    ) -> Result<Self> {
        let route = routes
            .last_route
            .ok_or_else(|| eyre::eyre!("no GCS data calls"))?;
        let requested = match mode {
            GcsTransportMode::Auto | GcsTransportMode::Http => GcsRoute::Http,
            GcsTransportMode::GrpcTls => GcsRoute::GrpcTls,
            GcsTransportMode::GrpcDirectPath => GcsRoute::DirectPathAlts,
            GcsTransportMode::Grpc if route != GcsRoute::Http => route,
            _ => bail!("unsupported GCS benchmark route"),
        };
        ensure!(requested == route, "unexpected GCS payload route");
        let (counts, rest) = match route {
            GcsRoute::Http => (routes.http, [routes.grpc_tls, routes.direct_path_alts]),
            GcsRoute::GrpcTls => (routes.grpc_tls, [routes.http, routes.direct_path_alts]),
            GcsRoute::DirectPathAlts => (routes.direct_path_alts, [routes.http, routes.grpc_tls]),
        };
        ensure!(rest == [GcsRouteCounters::default(); 2], "mixed GCS routes");
        let (rpcs, payload_bytes) = match flow {
            Flow::Upload if counts.read_bytes == 0 && counts.read_rpcs == 0 => {
                (counts.write_rpcs, counts.write_bytes)
            }
            Flow::Download if counts.write_bytes == 0 && counts.write_rpcs == 0 => {
                (counts.read_rpcs, counts.read_bytes)
            }
            _ => bail!("mixed transfer directions"),
        };
        ensure!(
            payload_bytes == transferred && payload_bytes >= bytes,
            "partial or inconsistent payload counts"
        );
        let evidence = Self {
            generations,
            flow,
            route: route.into(),
            rpcs,
            payload_bytes,
            retry_bytes: payload_bytes - bytes,
            peer: routes.last_direct_peer.map(|peer| match peer {
                DirectPathPeer::Ipv4 => "34.126.0.0/18".into(),
                DirectPathPeer::Ipv6 => "2001:4860:8040::/42".into(),
            }),
            alts_record: routes.alts_record.map(str::to_owned),
            ads_streams: routes.ads_streams,
            rls_requests: routes.rls_requests,
            alts_dials: routes.alts_dials,
            bound_calls: routes.bound_calls,
        };
        evidence.check(flow, bytes)?;
        Ok(evidence)
    }

    /// Check a saved transfer against its complete verified length
    pub fn check(&self, flow: Flow, bytes: u64) -> Result<()> {
        ensure!(
            self.flow == flow
                && bytes > 0
                && self.rpcs > 0
                && self.payload_bytes.checked_sub(self.retry_bytes) == Some(bytes),
            "invalid GCS payload counters"
        );
        self.generations.parse::<blake3::Hash>()?;
        if self.route == Route::DirectPathAlts {
            ensure!(
                matches!(
                    self.peer.as_deref(),
                    Some("34.126.0.0/18" | "2001:4860:8040::/42")
                ) && self.alts_record.as_deref() == Some("ALTSRP_GCM_AES128_REKEY")
                    && self.ads_streams > 0
                    && self.rls_requests > 0
                    && self.alts_dials > 0
                    && self.bound_calls >= self.rpcs,
                "missing ALTS proof"
            );
        } else {
            ensure!(
                self.peer.is_none() && self.bound_calls == 0,
                "unexpected DirectPath activity"
            );
        }
        Ok(())
    }

    /// Digest of the exact object versions
    pub fn generations(&self) -> &str {
        &self.generations
    }

    /// All bytes the transport handled, including repeated ranges
    pub fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }

    /// Bytes in excess of the verified object lengths
    pub fn retry_bytes(&self) -> u64 {
        self.retry_bytes
    }
}

/// End-to-end rate after all requested bytes pass verification
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Rate {
    /// Useful GiB per second
    pub gib_per_sec: f64,
    /// Equivalent gigabits per second
    pub gbps: f64,
    /// Fraction of the rated network speed
    pub nic_fraction: f64,
}

impl Rate {
    /// Convert unique bytes and process elapsed time into payload rates
    pub fn measured(bytes: u64, seconds: f64, nic_gbps: f64) -> Result<Self> {
        ensure!(
            bytes > 0
                && seconds.is_finite()
                && seconds > 0.0
                && nic_gbps.is_finite()
                && nic_gbps > 0.0,
            "invalid rate denominator"
        );
        let gib_per_sec = bytes as f64 / seconds / 1073741824.0;
        let gbps = gib_per_sec * 8.589934592;
        let nic_fraction = gbps / nic_gbps;
        ensure!(nic_fraction.is_finite(), "rate overflow");
        Ok(Self {
            gib_per_sec,
            gbps,
            nic_fraction,
        })
    }
}
