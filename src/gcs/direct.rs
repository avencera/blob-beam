//! Private DirectPath admission and authenticated transport

mod alts;
mod connector;
mod record;
use super::grpc::wire::handshaker;

use crate::gcs_auth::{
    GcsTokenProvider,
    alts::{AltsBound, DefaultGce, Field, ReacquireTls},
};
use alts::AltsHandshakeConfig;
use connector::AltsConnector;
use futures::future::BoxFuture;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::task::{Context, Poll};
use tonic::body::Body;
use tonic::transport::Channel;
use tower_service::Service;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ineligible {
    Credentials,
    Host,
    Disabled,
    Bootstrap,
    Metadata,
    Universe,
    Locality,
}

#[cfg_attr(not(test), expect(dead_code, reason = "zone and IPv6 feed discovery"))]
pub(crate) struct DirectPathEligibility {
    pub(crate) zone: String,
    pub(crate) ipv6: bool,
    bound: AltsBound,
}

impl DirectPathEligibility {
    #[expect(dead_code, reason = "discovery will supply the serving region")]
    pub(crate) async fn check(
        provider: Option<&GcsTokenProvider>,
        region: &str,
    ) -> Result<Self, Ineligible> {
        if !cfg!(target_os = "linux") {
            return Err(Ineligible::Host);
        }
        let product = tokio::fs::read_to_string("/sys/class/dmi/id/product_name")
            .await
            .map_err(|_| Ineligible::Host)?;
        Self::admit(provider, region, &product, |key| {
            std::env::var_os(key).map(|v| v.to_string_lossy().into_owned())
        })
        .await
    }

    async fn admit(
        provider: Option<&GcsTokenProvider>,
        region: &str,
        product: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, Ineligible> {
        let source = provider
            .and_then(DefaultGce::selected)
            .ok_or(Ineligible::Credentials)?;
        if env("GCE_METADATA_HOST").is_some()
            || !matches!(product.trim(), "Google" | "Google Compute Engine")
        {
            return Err(Ineligible::Host);
        }
        if env("GOOGLE_CLOUD_DISABLE_DIRECT_PATH")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            return Err(Ineligible::Disabled);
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
        if universe.trim() != "googleapis.com" {
            return Err(Ineligible::Universe);
        }
        let ["projects", project, "zones", name] =
            *zone.trim().split('/').collect::<Vec<_>>().as_slice()
        else {
            return Err(Ineligible::Metadata);
        };
        if project.is_empty()
            || region.is_empty()
            || !name.rsplit_once('-').is_some_and(|(prefix, suffix)| {
                prefix.eq_ignore_ascii_case(region)
                    && suffix.len() == 1
                    && suffix.as_bytes()[0].is_ascii_lowercase()
            })
        {
            return Err(Ineligible::Locality);
        }
        Ok(Self {
            zone: name.to_owned(),
            ipv6: addresses
                .split_whitespace()
                .any(|addr| addr.parse::<Ipv6Addr>().is_ok()),
            bound: source.bound(),
        })
    }

    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "only discovery can select a backend")
    )]
    pub(crate) async fn connect(
        &self,
        peer: SocketAddr,
        account: &str,
    ) -> Result<AltsChannel<'_>, ReacquireTls> {
        // only DirectPath backend networks may receive the handshaker's first flight
        let allowed = match peer.ip() {
            IpAddr::V4(ip) => matches!(ip.octets(), [34, 126, 0..64, _]),
            IpAddr::V6(ip) => {
                self.ipv6 && matches!(ip.segments(), [0x2001, 0x4860, 0x8040..0x8080, ..])
            }
        };
        if !allowed || peer.port() == 0 {
            return Err(ReacquireTls);
        }
        let config = AltsHandshakeConfig::new(account).map_err(|_| ReacquireTls)?;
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
    authorization: Option<http::HeaderValue>,
}

impl AltsChannel<'_> {
    pub(super) async fn prepare(&self) -> Result<Payload, ReacquireTls> {
        Ok(Payload {
            channel: self.channel.clone(),
            authorization: Some(self.bound.authorization().await?),
        })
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
        let Some(value) = self.authorization.take().filter(|_| {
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
        let response = self.channel.call(request);
        Box::pin(async move { response.await.map_err(std::io::Error::other) })
    }
}

#[cfg(test)]
#[path = "../../tests/e2e/gcs_alts_mock.rs"]
mod test_support;

#[cfg(test)]
mod tests {
    use super::{DirectPathEligibility, Ineligible, ReacquireTls, alts, test_support as mock};
    use crate::TransportConfig;
    use crate::gcs::grpc::Pool;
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
                let body = match path {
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
                DirectPathEligibility::admit(provider.as_ref(), "us-central1", "Google", |_| None)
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
                "GOOGLE_CLOUD_DISABLE_DIRECT_PATH",
                "true",
                Ineligible::Disabled,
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
                DirectPathEligibility::admit(Some(&provider), "us-central1", product, |k| (k
                    == key)
                    .then(|| value.to_owned()))
                .await
                .err(),
                Some(expected)
            );
        }
        assert_eq!(requests.lock().unwrap().as_slice(), [TOKEN]);
        assert_eq!(
            DirectPathEligibility::admit(Some(&provider), "us-central2", "Google", |_| None)
                .await
                .err(),
            Some(Ineligible::Locality)
        );
        let (impostor, _) = identity(true, "other").await;
        assert_eq!(
            DirectPathEligibility::admit(Some(&impostor), "us-central1", "Google", |_| None)
                .await
                .err(),
            Some(Ineligible::Metadata)
        );
    }

    #[tokio::test]
    async fn alts_pool_binds_only_payload_calls_and_fails_before_dispatch() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let pool = Pool::new(
                &TransportConfig {
                    connections: 1.try_into().unwrap(),
                    ..Default::default()
                },
                None,
            );
            let mut occupied = None;
            for allowed in [true, false] {
                let (provider, log) = identity(allowed, "Google").await;
                let eligible = DirectPathEligibility::admit(
                    Some(&provider),
                    "US-CENTRAL1",
                    "Google Compute Engine\n",
                    |_| None,
                )
                .await
                .unwrap();
                assert_eq!(eligible.zone, "us-central1-a");
                assert!(eligible.ipv6);
                let (local, peer, mut calls) = mock::start().await;
                assert_eq!(
                    eligible.connect(peer, mock::ACCOUNT).await.err(),
                    Some(ReacquireTls)
                );
                let config = alts::test_support::local(local, mock::ACCOUNT);
                let channel = eligible.dial(peer, config).await.unwrap();
                if allowed {
                    for _ in 0..2 {
                        let (mut grpc, _permit) = pool.acquire_alts(&channel).await.unwrap();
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
                    occupied = Some(pool.acquire_alts(&channel).await.unwrap().1);
                } else {
                    // a failed token request must not queue behind the only data permit
                    let result =
                        tokio::time::timeout(Duration::from_secs(1), pool.acquire_alts(&channel))
                            .await;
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
