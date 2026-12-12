//! Keep the HTTP endpoint private to the authenticated connector

use std::io;
use std::net::SocketAddr;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::BoxFuture;
use http::Uri;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tonic::transport::{Channel, Endpoint};
use tower_service::Service;

use super::{alts::AltsHandshakeConfig, record::AltsStream};

const DIAL: &str = "http://storage.googleapis.com";
// match src/gcs/grpc/pool.rs HTTP/2 flow-control windows and stream buffer
const STREAM_WINDOW: u32 = 16 << 20;
const CONN_WINDOW: u32 = 64 << 20;
const STREAMS: usize = 8;

pub(super) struct AltsConnector {
    peer: SocketAddr,
    handshake: AltsHandshakeConfig,
}

impl AltsConnector {
    pub(super) async fn connect(
        peer: SocketAddr,
        handshake: AltsHandshakeConfig,
    ) -> Result<Channel, tonic::transport::Error> {
        Endpoint::from_static(DIAL)
            .origin(Uri::from_static("https://storage.googleapis.com"))
            .connect_timeout(Duration::from_secs(15))
            .http2_adaptive_window(false)
            .initial_stream_window_size(STREAM_WINDOW)
            .initial_connection_window_size(CONN_WINDOW)
            .buffer_size(STREAMS)
            .connect_with_connector(Self { peer, handshake })
            .await
    }
}

impl Service<Uri> for AltsConnector {
    type Response = TokioIo<AltsStream<TcpStream>>;
    type Error = io::Error;
    type Future = BoxFuture<'static, io::Result<Self::Response>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let addr = self.peer;
        let handshake = self.handshake.clone();
        Box::pin(async move {
            if uri != Uri::from_static(DIAL) {
                return Err(io::Error::other("unexpected ALTS endpoint"));
            }
            let peer = TcpStream::connect(addr)
                .await
                .inspect_err(|_| log::debug!(target: "blob_beam::directpath", "tcp refused"))?;
            log::debug!(target: "blob_beam::directpath", "tcp ready");
            peer.set_nodelay(true)?;
            let stream = handshake
                .handshake(peer)
                .await
                .inspect_err(|e| log::debug!(target: "blob_beam::directpath", "handshake {e:?}"))?;
            log::debug!(target: "blob_beam::directpath", "authenticated");
            Ok(TokioIo::new(stream))
        })
    }
}
