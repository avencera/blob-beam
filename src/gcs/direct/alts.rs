//! The local GCE handshaker authenticates the peer before HTTP/2 starts

use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};
use http::uri::PathAndQuery;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, client::Grpc, transport::Endpoint};
use tonic_prost::ProstCodec;

use super::handshaker::{
    HandshakerReq, HandshakerResp, HandshakerResult, Identity, Name, NextHandshakeMessageReq,
    Request as Step, RpcProtocolVersions, StartClientHandshakeReq, Version,
};
use super::record::AltsStream;

const LIMIT: usize = 16;
static HANDSHAKES: Semaphore = Semaphore::const_new(LIMIT);
const DEADLINE: Duration = Duration::from_secs(10);
const FRAME: usize = 1 << 20;
const BUDGET: usize = 4 << 20;
pub(super) const PROTOCOL: &str = "ALTSRP_GCM_AES128_REKEY";
const RPC: Version = Version { major: 2, minor: 1 };

#[derive(Clone)]
pub(super) struct AltsHandshakeConfig {
    endpoint: Endpoint,
    account: Option<Arc<str>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Failure {
    LocalService,
    Protocol,
    Identity,
    Version,
    Limit,
    Stalled,
    Peer,
    Timeout,
}

impl From<Failure> for io::Error {
    fn from(reason: Failure) -> Self {
        io::Error::other(format!("ALTS handshake failed ({reason:?})"))
    }
}

impl AltsHandshakeConfig {
    // google-c2p uses the storage target name and no account list, as in grpc-go
    pub(super) fn new(account: Option<&str>) -> Result<Self, Failure> {
        if account.is_some_and(|name| name.is_empty() || name.trim() != name) {
            return Err(Failure::Identity);
        }
        Ok(Self {
            endpoint: Endpoint::from_static("http://metadata.google.internal.:8080"),
            account: account.map(Arc::from),
        })
    }

    fn start(&self) -> HandshakerReq {
        let start = StartClientHandshakeReq {
            handshake_security_protocol: 2,
            application_protocols: vec!["grpc".into()],
            record_protocols: vec![PROTOCOL.into()],
            target_name: "storage.googleapis.com".into(),
            target_identities: self
                .account
                .iter()
                .map(|name| Identity {
                    identity_oneof: Some(Name::ServiceAccount(name.to_string())),
                })
                .collect(),
            rpc_versions: Some(RpcProtocolVersions {
                min_rpc_version: Some(RPC),
                max_rpc_version: Some(RPC),
            }),
        };
        HandshakerReq {
            req: Some(Step::ClientStart(start)),
        }
    }

    fn finish<S>(
        &self,
        result: HandshakerResult,
        peer: S,
        leftover: &[u8],
    ) -> Result<AltsStream<S>, Failure> {
        if result.application_protocol != "grpc" || result.record_protocol != PROTOCOL {
            return Err(Failure::Protocol);
        }
        let name = result
            .peer_identity
            .as_ref()
            .and_then(|id| id.identity_oneof.as_ref());
        if !matches!(name, Some(Name::ServiceAccount(account)) if !account.trim().is_empty() && self.account.as_deref().is_none_or(|expected|account==expected))
        {
            return Err(Failure::Identity);
        }
        let versions = result.peer_rpc_versions.ok_or(Failure::Version)?;
        if versions.min_rpc_version.is_none_or(|min| min > RPC)
            || versions.max_rpc_version.is_none_or(|max| max < RPC)
        {
            return Err(Failure::Version);
        }
        AltsStream::client(peer, &result.key_data, result.max_frame_size, leftover)
            .map_err(|_| Failure::Protocol)
    }

    pub(super) async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        peer: S,
    ) -> Result<AltsStream<S>, Failure> {
        timeout(DEADLINE, async {
            let _permit = HANDSHAKES.acquire().await.expect("static semaphore");
            let channel = self
                .endpoint
                .connect()
                .await
                .map_err(|_| Failure::LocalService)?;
            let mut grpc = Grpc::new(channel)
                .max_encoding_message_size(FRAME + 1024)
                .max_decoding_message_size(FRAME + 1024);
            grpc.ready().await.map_err(|_| Failure::LocalService)?;
            let (tx, rx) = mpsc::channel(1);
            tx.send(self.start())
                .await
                .map_err(|_| Failure::LocalService)?;
            let replies = grpc
                .streaming(
                    Request::new(ReceiverStream::new(rx)),
                    PathAndQuery::from_static("/grpc.gcp.HandshakerService/DoHandshake"),
                    ProstCodec::<HandshakerReq, HandshakerResp>::default(),
                )
                .await
                .map_err(|_| Failure::LocalService)?
                .into_inner();
            self.relay(peer, &tx, replies).await
        })
        .await
        .map_err(|_| Failure::Timeout)?
    }

    async fn relay<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        mut peer: S,
        tx: &mpsc::Sender<HandshakerReq>,
        mut replies: impl Stream<Item = Result<HandshakerResp, tonic::Status>> + Unpin,
    ) -> Result<AltsStream<S>, Failure> {
        let mut input = Vec::new();
        let mut budget = BUDGET;
        loop {
            let response = replies
                .next()
                .await
                .and_then(Result::ok)
                .ok_or(Failure::LocalService)?;
            let consumed = response.bytes_consumed as usize;
            if response.status.is_some_and(|s| s.code != 0) || consumed > input.len() {
                return Err(Failure::Protocol);
            }
            let output = &response.out_frames;
            if output.len() > FRAME {
                return Err(Failure::Limit);
            }
            budget = budget.checked_sub(output.len()).ok_or(Failure::Limit)?;
            input.drain(..consumed);
            peer.write_all(output).await.map_err(|_| Failure::Peer)?;
            peer.flush().await.map_err(|_| Failure::Peer)?;
            if let Some(result) = response.result {
                return self.finish(result, peer, &input);
            }
            // a partial flight can need more bytes before the handshaker consumes any
            if consumed == 0 && output.is_empty() && input.is_empty() {
                return Err(Failure::Stalled);
            }
            let started = Instant::now();
            let mut block = [0; 16 * 1024];
            let n = peer.read(&mut block).await.map_err(|_| Failure::Peer)?;
            if n == 0 {
                return Err(Failure::Peer);
            }
            input.extend_from_slice(&block[..n]);
            if input.len() > FRAME {
                return Err(Failure::Limit);
            }
            // charge retained bytes each time they cross the local RPC boundary
            budget = budget.checked_sub(input.len()).ok_or(Failure::Limit)?;
            let next = NextHandshakeMessageReq {
                in_bytes: input.clone(),
                network_latency_ms: started.elapsed().as_millis() as u32,
            };
            tx.send(HandshakerReq {
                req: Some(Step::Next(next)),
            })
            .await
            .map_err(|_| Failure::LocalService)?;
        }
    }
}

#[cfg(test)]
pub(super) mod test_support {
    use super::{AltsHandshakeConfig, Endpoint};
    use std::net::SocketAddr;

    pub(crate) fn local(addr: SocketAddr, account: &str) -> AltsHandshakeConfig {
        assert!(addr.ip().is_loopback());
        let mut config = AltsHandshakeConfig::new(Some(account)).unwrap();
        config.endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
        config
    }
}

#[cfg(test)]
mod tests {
    use super::super::{handshaker::HandshakerStatus, record::test_support::server};
    use super::*;
    use tokio::io::duplex;
    use tokio_stream::iter;

    fn response() -> HandshakerResp {
        HandshakerResp {
            out_frames: b"hello".to_vec(),
            status: Some(HandshakerStatus { code: 0 }),
            ..Default::default()
        }
    }

    fn success() -> HandshakerResult {
        HandshakerResult {
            application_protocol: "grpc".into(),
            record_protocol: PROTOCOL.into(),
            key_data: vec![1; 44],
            peer_identity: Some(Identity {
                identity_oneof: Some(Name::ServiceAccount("storage".into())),
            }),
            peer_rpc_versions: Some(RpcProtocolVersions {
                min_rpc_version: Some(Version { major: 2, minor: 0 }),
                max_rpc_version: Some(RPC),
            }),
            max_frame_size: 1 << 20,
        }
    }

    #[test]
    fn reject_bad_negotiation() {
        let config = AltsHandshakeConfig::new(Some("storage")).unwrap();
        let rejected = |f: fn(&mut HandshakerResult), error| {
            let mut result = success();
            f(&mut result);
            assert_eq!(config.finish(result, (), &[]).err(), Some(error));
        };
        rejected(|r| r.key_data.truncate(43), Failure::Protocol);
        rejected(|r| r.application_protocol.clear(), Failure::Protocol);
        rejected(|r| r.record_protocol.clear(), Failure::Protocol);
        rejected(|r| r.max_frame_size = 1024, Failure::Protocol);
        rejected(|r| r.peer_identity = None, Failure::Identity);
        rejected(
            |r| {
                r.peer_identity.as_mut().unwrap().identity_oneof =
                    Some(Name::Hostname("storage".into()))
            },
            Failure::Identity,
        );
        rejected(
            |r| {
                r.peer_identity.as_mut().unwrap().identity_oneof =
                    Some(Name::ServiceAccount("other".into()))
            },
            Failure::Identity,
        );
        rejected(
            |r| {
                r.peer_rpc_versions.as_mut().unwrap().min_rpc_version =
                    Some(Version { major: 2, minor: 2 })
            },
            Failure::Version,
        );
        rejected(
            |r| {
                r.peer_rpc_versions.as_mut().unwrap().max_rpc_version =
                    Some(Version { major: 2, minor: 0 })
            },
            Failure::Version,
        );
    }

    #[tokio::test]
    async fn relay_errors_close_the_peer() {
        let config = AltsHandshakeConfig::new(Some("storage")).unwrap();
        let (tx, _rx) = mpsc::channel(1);
        for (reply, expected) in [
            (
                HandshakerResp {
                    bytes_consumed: 1,
                    ..response()
                },
                Failure::Protocol,
            ),
            (
                HandshakerResp {
                    status: Some(HandshakerStatus { code: 3 }),
                    ..response()
                },
                Failure::Protocol,
            ),
            (
                HandshakerResp {
                    out_frames: vec![],
                    ..response()
                },
                Failure::Stalled,
            ),
            (
                HandshakerResp {
                    out_frames: vec![0; FRAME + 1],
                    ..response()
                },
                Failure::Limit,
            ),
            (response(), Failure::Peer),
        ] {
            let (peer, mut remote) = duplex(128);
            remote.shutdown().await.unwrap();
            assert_eq!(
                config.relay(peer, &tx, iter([Ok(reply)])).await.err(),
                Some(expected)
            );
            let mut data = Vec::new();
            remote.read_to_end(&mut data).await.unwrap();
            assert_eq!(
                data,
                if expected == Failure::Peer {
                    b"hello".as_slice()
                } else {
                    &[]
                }
            );
        }
    }

    #[tokio::test]
    async fn split_peer_flight_can_require_more_bytes_without_consuming_any() {
        let config = AltsHandshakeConfig::new(Some("storage")).unwrap();
        let (peer, mut remote) = duplex(128);
        let (tx, mut rx) = mpsc::channel::<HandshakerReq>(2);
        let (responses, replies) = mpsc::channel(2);
        let script = async {
            remote.write_all(b"a").await.unwrap();
            responses.send(Ok(response())).await.unwrap();
            let Some(Step::Next(first)) = rx.recv().await.unwrap().req else {
                panic!()
            };
            assert_eq!(first.in_bytes, b"a");
            remote.write_all(b"b").await.unwrap();
            responses
                .send(Ok(HandshakerResp {
                    out_frames: vec![],
                    ..response()
                }))
                .await
                .unwrap();
            let Some(Step::Next(second)) = rx.recv().await.unwrap().req else {
                panic!()
            };
            assert_eq!(second.in_bytes, b"ab");
            responses
                .send(Ok(HandshakerResp {
                    bytes_consumed: 2,
                    result: Some(success()),
                    ..response()
                }))
                .await
                .unwrap();
        };
        let (stream, ()) = tokio::join!(
            async move { config.relay(peer, &tx, ReceiverStream::new(replies)).await },
            script
        );
        assert!(stream.is_ok());
    }

    #[tokio::test]
    async fn relay_preserves_unconsumed_bytes_and_initial_record() {
        let (peer, mut remote) = duplex(256);
        let (tx, mut rx) = mpsc::channel::<HandshakerReq>(2);
        remote.write_all(b"ab").await.unwrap();
        let mut remote = server(remote, &[1; 44]);
        let config = AltsHandshakeConfig::new(Some("storage")).unwrap();
        let (responses, replies) = mpsc::channel(2);
        let script = async {
            responses.send(Ok(response())).await.unwrap();
            let Some(Step::Next(first)) = rx.recv().await.unwrap().req else {
                panic!()
            };
            assert_eq!(first.in_bytes, b"ab");
            remote.write_all(b"settings").await.unwrap();
            responses
                .send(Ok(HandshakerResp {
                    bytes_consumed: 1,
                    out_frames: vec![],
                    ..response()
                }))
                .await
                .unwrap();
            let Some(Step::Next(second)) = rx.recv().await.unwrap().req else {
                panic!()
            };
            assert_eq!(second.in_bytes[0], b'b');
            assert_eq!(second.in_bytes.len(), 33);
            responses
                .send(Ok(HandshakerResp {
                    bytes_consumed: 1,
                    result: Some(success()),
                    ..response()
                }))
                .await
                .unwrap();
        };
        let (stream, ()) = tokio::join!(
            config.relay(peer, &tx, ReceiverStream::new(replies)),
            script
        );
        let mut settings = [0; 8];
        stream.unwrap().read_exact(&mut settings).await.unwrap();
        assert_eq!(&settings, b"settings");
    }

    #[tokio::test(start_paused = true)]
    async fn handshake_deadline_includes_queue_time() {
        assert_eq!(LIMIT, 16);
        let _all = HANDSHAKES.acquire_many(16).await.unwrap();
        let config = AltsHandshakeConfig::new(Some("storage")).unwrap();
        let result = config.handshake(duplex(64).0).await;
        assert_eq!(result.err(), Some(Failure::Timeout));
    }
}
