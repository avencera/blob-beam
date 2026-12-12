//! Independent HTTP/2 channels with admission held until trailers

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::client::Grpc;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::TransportConfig;

pub(super) const PAYLOAD: usize = 2 << 20;
const ENVELOPE: usize = PAYLOAD + (128 << 10);
const STREAMS: usize = 4;
const CHANNELS: usize = 8;

pub(crate) struct Pool {
    data: Vec<Channel>,
    next: AtomicUsize,
    bytes: Arc<Semaphore>,
    control: Channel,
    controls: Arc<Semaphore>,
    pub(super) timeout: Duration,
}

pub(super) enum Lane {
    Data,
    Control,
}

impl Pool {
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
        Self {
            data: (0..count).map(|_| endpoint.connect_lazy()).collect(),
            next: AtomicUsize::new(0),
            // reserve decoder and one replay/reorder buffer together, across all principals
            bytes: Arc::new(Semaphore::new(streams * (ENVELOPE + PAYLOAD))),
            control: endpoint.connect_lazy(),
            controls: Arc::new(Semaphore::new(STREAMS)),
            timeout,
        }
    }

    pub(super) async fn acquire(&self, lane: Lane) -> (Grpc<Channel>, OwnedSemaphorePermit) {
        let (channel, permit) = match lane {
            Lane::Data => {
                let permit = self
                    .bytes
                    .clone()
                    .acquire_many_owned((ENVELOPE + PAYLOAD) as u32)
                    .await;
                let i = self.next.fetch_add(1, Ordering::Relaxed) % self.data.len();
                (&self.data[i], permit)
            }
            // status and cancellation cannot queue behind stalled data streams
            Lane::Control => (&self.control, self.controls.clone().acquire_owned().await),
        };
        let grpc = Grpc::new(channel.clone())
            .max_decoding_message_size(ENVELOPE)
            .max_encoding_message_size(ENVELOPE);
        (grpc, permit.expect("pool never closes"))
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
        use crate::gcs_auth::{GcsTokenProvider, MetadataServer};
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
            provider: Some(provider),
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
}
