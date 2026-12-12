//! Independent HTTP/2 channels with admission held until trailers

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::client::Grpc;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::TransportConfig;
use crate::gcs::direct::{AltsChannel, Payload};
use crate::gcs_auth::alts::ReacquireTls;

pub(super) const PAYLOAD: usize = 2 << 20;
const ENVELOPE: usize = PAYLOAD + (128 << 10);
const STREAMS: usize = 4;
const CHANNELS: usize = 8;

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
    endpoint: Endpoint,
    max_age: Option<Duration>,
    data: Vec<Mutex<Slot>>,
    next: AtomicUsize,
    bytes: Arc<Semaphore>,
    control: Mutex<Slot>,
    controls: Arc<Semaphore>,
    pub(super) timeout: Duration,
}

pub(super) enum Lane {
    Data,
    Control,
}

impl Pool {
    #[cfg_attr(not(test), expect(dead_code, reason = "awaiting DirectPath discovery"))]
    pub(crate) async fn acquire_alts(
        &self,
        channel: &AltsChannel<'_>,
    ) -> Result<(Grpc<Payload>, OwnedSemaphorePermit), ReacquireTls> {
        let permit = self.data_permit().await;
        let grpc = Grpc::new(channel.prepare().await?)
            .max_decoding_message_size(ENVELOPE)
            .max_encoding_message_size(ENVELOPE);
        Ok((grpc, permit))
    }

    async fn data_permit(&self) -> OwnedSemaphorePermit {
        self.bytes
            .clone()
            .acquire_many_owned((ENVELOPE + PAYLOAD) as u32)
            .await
            .expect("pool never closes")
    }

    pub(crate) fn new(config: &TransportConfig, emulator: Option<SocketAddr>) -> Self {
        let timeout = config.stall_timeout;
        let endpoint = match emulator {
            Some(addr) => {
                Endpoint::from_shared(format!("http://{addr}")).expect("loopback address")
            }
            None => Endpoint::from_static("https://storage.googleapis.com:443")
                .tls_config(ClientTlsConfig::new().with_webpki_roots())
                .expect("static storage TLS endpoint"),
        }
        .connect_timeout(timeout)
        .tcp_nodelay(true)
        .http2_adaptive_window(false)
        .initial_stream_window_size(16 << 20)
        .initial_connection_window_size(64 << 20)
        .buffer_size(STREAMS);

        let count = config.connections.get().min(CHANNELS);
        let streams = config.connections.get().min(count * STREAMS);
        let data = (0..count)
            .map(|_| Mutex::new(Slot::new(&endpoint)))
            .collect();
        let control = Mutex::new(Slot::new(&endpoint));
        Self {
            endpoint,
            max_age: config.max_connection_age,
            data,
            next: AtomicUsize::new(0),
            // reserve decoder and one replay/reorder buffer together, across all principals
            bytes: Arc::new(Semaphore::new(streams * (ENVELOPE + PAYLOAD))),
            control,
            controls: Arc::new(Semaphore::new(STREAMS)),
            timeout,
        }
    }

    fn checkout(&self, slot: &Mutex<Slot>) -> Channel {
        let mut guard = slot.lock().expect("gRPC channel slot");
        // replace expired channels for new RPCs while in-flight streams finish on their clones
        if let Some(max_age) = self.max_age
            && guard.created.elapsed() >= max_age
        {
            *guard = Slot::new(&self.endpoint);
        }
        guard.channel.clone()
    }

    pub(super) async fn acquire(&self, lane: Lane) -> (Grpc<Channel>, OwnedSemaphorePermit) {
        let (channel, permit) = match lane {
            Lane::Data => {
                let permit = self.data_permit().await;
                let i = self.next.fetch_add(1, Ordering::Relaxed) % self.data.len();
                (self.checkout(&self.data[i]), permit)
            }
            // status and cancellation cannot queue behind stalled data streams
            Lane::Control => (
                self.checkout(&self.control),
                self.controls
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("pool never closes"),
            ),
        };
        let grpc = Grpc::new(channel)
            .max_decoding_message_size(ENVELOPE)
            .max_encoding_message_size(ENVELOPE);
        (grpc, permit)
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
        let pool = Pool::new(&cfg, None);
        let (_, data) = pool.acquire(Lane::Data).await;
        assert_eq!(pool.bytes.available_permits(), 0);
        let (_, control) = timeout(Duration::from_secs(1), pool.acquire(Lane::Control))
            .await
            .unwrap();
        assert_eq!(control.num_permits(), 1);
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
        let pool = Arc::new(Pool::new(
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
            assert_eq!(pool.controls.available_permits(), super::STREAMS);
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
        let pool = Arc::new(Pool::new(&cfg, Some(addr)));
        let client = super::super::Client { pool, auth: None };
        let bucket = "bucket".parse()?;
        let _ = client.bucket(&bucket).await;
        assert_eq!(connections.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_millis(70)).await;
        let _ = client.bucket(&bucket).await;
        assert_eq!(connections.load(Ordering::SeqCst), 2);
        server.abort();
        Ok(())
    }
}
