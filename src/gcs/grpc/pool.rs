//! Independent HTTP/2 channels with admission held until trailers

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::client::Grpc;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::TransportConfig;
use crate::gcs::direct::{Backend, Payload, Selected};
use crate::gcs::{GcsRoute, GcsTransportMode, Metrics};

pub(crate) const PAYLOAD: usize = 2 << 20;
const ENVELOPE: usize = PAYLOAD + (128 << 10);
pub(crate) const STREAMS: usize = 8;
pub(crate) const MAX_CHANNELS: usize = 32;
pub(crate) const STREAM_WINDOW: u32 = 16 << 20;
pub(crate) const CONN_WINDOW: u32 = 64 << 20;

fn control_permits(channels: usize) -> usize {
    (channels * 2).clamp(4, 32)
}

struct Slot {
    channel: Channel,
    created: Instant,
}

impl Slot {
    fn new(endpoint: &Endpoint) -> Self {
        Self {
            channel: endpoint.connect_lazy(),
            created: Instant::now(),
        }
    }
}

pub(crate) struct Pool {
    pub(super) metrics: Metrics,
    pub(super) strict: bool,
    endpoint: Endpoint,
    control_endpoint: Endpoint,
    max_age: Option<Duration>,
    data: Vec<Mutex<Slot>>,
    next: AtomicUsize,
    bytes: Arc<Semaphore>,
    control: Mutex<Slot>,
    controls: Arc<Semaphore>,
    pub(super) timeout: Duration,
}

#[derive(Clone, Copy)]
pub(super) enum Lane {
    Data,
    Control,
}

impl Pool {
    pub(crate) fn channel_count(config: &TransportConfig) -> usize {
        config.connections.get().min(MAX_CHANNELS)
    }

    pub(crate) async fn data_permit(&self) -> OwnedSemaphorePermit {
        self.bytes
            .clone()
            .acquire_many_owned((ENVELOPE + PAYLOAD) as u32)
            .await
            .expect("pool never closes")
    }

    pub(crate) fn with_metrics(
        metrics: Metrics,
        config: &TransportConfig,
        emulator: Option<SocketAddr>,
    ) -> Self {
        let endpoint = match emulator {
            Some(addr) => {
                Endpoint::from_shared(format!("http://{addr}")).expect("loopback address")
            }
            None => Endpoint::from_static("https://storage.googleapis.com:443")
                .tls_config(ClientTlsConfig::new().with_webpki_roots())
                .expect("static storage TLS endpoint"),
        };
        Self::from_endpoint(metrics, config, endpoint)
    }

    pub(crate) fn from_endpoint(
        metrics: Metrics,
        config: &TransportConfig,
        endpoint: Endpoint,
    ) -> Self {
        let timeout = config.stall_timeout;
        let count = Self::channel_count(config);
        let streams = config.connections.get().min(count * STREAMS);
        let control_cap = control_permits(count);
        let base = endpoint
            .connect_timeout(timeout)
            .tcp_nodelay(true)
            .http2_adaptive_window(false)
            .initial_stream_window_size(STREAM_WINDOW)
            .initial_connection_window_size(CONN_WINDOW);
        let endpoint = base.clone().buffer_size(STREAMS);
        let control_endpoint = base.buffer_size(control_cap);

        let data = (0..count)
            .map(|_| Mutex::new(Slot::new(&endpoint)))
            .collect();
        let control = Mutex::new(Slot::new(&control_endpoint));
        Self {
            endpoint,
            control_endpoint,
            metrics,
            strict: config.gcs_transport == GcsTransportMode::GrpcDirectPath,
            max_age: config.max_connection_age,
            data,
            next: AtomicUsize::new(0),
            // reserve decoder and one replay/reorder buffer together, across all principals
            bytes: Arc::new(Semaphore::new(streams * (ENVELOPE + PAYLOAD))),
            control,
            controls: Arc::new(Semaphore::new(control_cap)),
            timeout,
        }
    }

    fn checkout(&self, slot: &Mutex<Slot>, endpoint: &Endpoint) -> Channel {
        let mut guard = slot.lock().expect("gRPC channel slot");
        // replace expired channels for new RPCs while in-flight streams finish on their clones
        if let Some(max_age) = self.max_age
            && guard.created.elapsed() >= max_age
        {
            *guard = Slot::new(endpoint);
        }
        guard.channel.clone()
    }

    pub(super) async fn acquire(&self, lane: Lane, selected: Option<Selected>) -> Call {
        let permit = match lane {
            Lane::Data => self.data_permit().await,
            Lane::Control => self
                .controls
                .clone()
                .acquire_owned()
                .await
                .expect("pool never closes"),
        };
        let (payload, backend) = if let Some(selected) = selected {
            (selected.payload, Some(selected.backend))
        } else {
            let (slot, endpoint) = match lane {
                Lane::Data => (
                    &self.data[self.next.fetch_add(1, Ordering::Relaxed) % self.data.len()],
                    &self.endpoint,
                ),
                Lane::Control => (&self.control, &self.control_endpoint),
            };
            (Payload::tls(self.checkout(slot, endpoint)), None)
        };
        let grpc = Grpc::new(payload)
            .max_decoding_message_size(ENVELOPE)
            .max_encoding_message_size(ENVELOPE);
        Call {
            grpc,
            permit,
            backend,
            metrics: self.metrics.clone(),
        }
    }
}

pub(super) struct Call {
    pub grpc: Grpc<Payload>,
    pub permit: OwnedSemaphorePermit,
    pub backend: Option<Backend>,
    metrics: Metrics,
}
impl Call {
    pub fn route(&self) -> GcsRoute {
        if self.backend.is_some() {
            GcsRoute::DirectPathAlts
        } else {
            GcsRoute::GrpcTls
        }
    }
    pub fn start(&self, write: bool) {
        self.metrics.start(
            self.route(),
            self.backend.as_ref().map(Backend::class),
            write,
        )
    }
    pub fn report(&self, metadata: &tonic::metadata::MetadataMap) {
        if let Some(backend) = &self.backend {
            backend.report(metadata)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Lane, Pool};
    use crate::TransportConfig;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn full_data_budget_leaves_control_capacity() {
        let cfg = TransportConfig {
            connections: 1.try_into().unwrap(),
            ..Default::default()
        };
        let pool = Pool::with_metrics(Default::default(), &cfg, None);
        let data = pool.acquire(Lane::Data, None).await.permit;
        assert_eq!(pool.bytes.available_permits(), 0);
        let control = timeout(Duration::from_secs(1), pool.acquire(Lane::Control, None))
            .await
            .unwrap();
        assert_eq!(control.permit.num_permits(), 1);
        assert_eq!(pool.bytes.available_permits(), 0);
        drop(data);
        assert_eq!(
            pool.bytes.available_permits(),
            super::ENVELOPE + super::PAYLOAD
        );
    }

    #[tokio::test]
    async fn refresh_does_not_occupy_control_capacity() -> eyre::Result<()> {
        use super::super::Client;
        use crate::gcs_auth::{BearerAuth, GcsTokenProvider, MetadataServer};
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tonic::{Status, body::Body};

        let identity = TcpListener::bind("127.0.0.1:0").await?;
        let provider = GcsTokenProvider::metadata(MetadataServer::new(&format!(
            "http://{}",
            identity.local_addr()?
        ))?)?;
        let storage = TcpListener::bind("127.0.0.1:0").await?;
        let pool = Arc::new(Pool::with_metrics(
            Default::default(),
            &TransportConfig::default(),
            Some(storage.local_addr()?),
        ));
        tokio::spawn(async move {
            let (socket, _) = storage.accept().await.unwrap();
            let service = service_fn(|_| async {
                Ok::<_, Infallible>(Status::unauthenticated("expired").into_http::<Body>())
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });
        let client = Client {
            direct: None,
            pool: pool.clone(),
            auth: Some(BearerAuth::Provider(provider)),
        };
        let bucket = "bucket".parse()?;
        let exchange = async {
            let (mut socket, _) = identity.accept().await?;
            let mut request = [0; 4096];
            assert!(socket.read(&mut request).await? > 0);
            let body = r#"{"access_token":"old","token_type":"Bearer","expires_in":3600}"#;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await?;
            let (_refresh, _) = identity.accept().await?;
            assert_eq!(
                pool.controls.available_permits(),
                super::control_permits(Pool::channel_count(&TransportConfig::default()))
            );
            Ok::<_, eyre::Report>(())
        };
        tokio::select! {
            _ = client.bucket(&bucket) => panic!("expected a pending refresh"),
            result = timeout(Duration::from_secs(3), exchange) => result??,
        }
        Ok(())
    }

    #[tokio::test]
    async fn max_connection_age_rotates_channels_for_new_requests() -> eyre::Result<()> {
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;
        use tonic::{Status, body::Body};

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let connections = Arc::new(AtomicUsize::new(0));
        let count = connections.clone();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let service = service_fn(|_| async {
                        Ok::<_, Infallible>(Status::not_found("empty").into_http::<Body>())
                    });
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        let cfg = TransportConfig {
            connections: 1.try_into().unwrap(),
            max_connection_age: Some(Duration::from_millis(50)),
            ..Default::default()
        };
        let pool = Arc::new(Pool::with_metrics(Default::default(), &cfg, Some(addr)));
        let client = super::super::Client {
            pool,
            auth: None,
            direct: None,
        };
        let bucket = "bucket".parse()?;
        let _ = client.bucket(&bucket).await;
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_millis(70)).await;
        let _ = client.bucket(&bucket).await;
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn pool_scales_channels_streams_and_control_with_connections() {
        let one = Pool::with_metrics(
            Default::default(),
            &TransportConfig {
                connections: 1.try_into().unwrap(),
                ..Default::default()
            },
            None,
        );
        assert_eq!(one.data.len(), 1);
        assert_eq!(one.controls.available_permits(), 4);
        assert_eq!(
            one.bytes.available_permits(),
            super::ENVELOPE + super::PAYLOAD
        );

        let wide = Pool::with_metrics(
            Default::default(),
            &TransportConfig {
                connections: 192.try_into().unwrap(),
                ..Default::default()
            },
            None,
        );
        assert_eq!(wide.data.len(), super::MAX_CHANNELS);
        assert_eq!(wide.controls.available_permits(), 32);
        assert_eq!(
            wide.bytes.available_permits(),
            192 * (super::ENVELOPE + super::PAYLOAD)
        );
    }
}
