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
}
