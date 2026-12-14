//! Loopback GCE handshaker and storage service shared by the connector and pool tests

use super::{handshaker as wire, record::test_support::server};
use futures::future::BoxFuture;
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{convert::Infallible, net::SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::server::{Grpc, StreamingService, UnaryService};
use tonic::{Request, Response, Status, Streaming};
use tonic_prost::ProstCodec;

pub(super) const ACCOUNT: &str = "storage@example.test";
pub(super) const KEY: [u8; 44] = [42; 44];
const RECORD: &str = "ALTSRP_GCM_AES128_REKEY";

pub(super) struct Handshake;

impl StreamingService<wire::HandshakerReq> for Handshake {
    type Response = wire::HandshakerResp;
    type ResponseStream = ReceiverStream<Result<Self::Response, Status>>;
    type Future = BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<Streaming<wire::HandshakerReq>>) -> Self::Future {
        Box::pin(async move {
            let mut input = request.into_inner();
            let Some(wire::Request::ClientStart(start)) = input.message().await?.unwrap().req
            else {
                panic!()
            };
            assert_eq!(start.handshake_security_protocol, 2);
            assert_eq!(start.application_protocols, ["grpc"]);
            assert_eq!(start.record_protocols, [RECORD]);
            assert_eq!(start.target_name, "storage.googleapis.com");
            let version = Some(wire::Version { major: 2, minor: 1 });
            let versions = start.rpc_versions.unwrap();
            assert_eq!(versions.min_rpc_version, version);
            assert_eq!(versions.max_rpc_version, version);
            let [target] = start.target_identities.as_slice() else {
                panic!()
            };
            assert!(
                matches!(&target.identity_oneof, Some(wire::Name::ServiceAccount(name)) if name == ACCOUNT)
            );
            let (tx, rx) = mpsc::channel(2);
            tokio::spawn(async move {
                tx.send(Ok(wire::HandshakerResp {
                    out_frames: b"HELLO".to_vec(),
                    status: Some(wire::HandshakerStatus { code: 0 }),
                    ..Default::default()
                }))
                .await
                .unwrap();
                let Some(wire::Request::Next(next)) = input.message().await.unwrap().unwrap().req
                else {
                    panic!()
                };
                assert_eq!(next.in_bytes[0], b'!');
                tx.send(Ok(wire::HandshakerResp {
                    bytes_consumed: 1,
                    status: Some(wire::HandshakerStatus { code: 0 }),
                    result: Some(wire::HandshakerResult {
                        application_protocol: "grpc".into(),
                        record_protocol: RECORD.into(),
                        key_data: KEY.to_vec(),
                        peer_identity: Some(wire::Identity {
                            identity_oneof: Some(wire::Name::ServiceAccount(ACCOUNT.into())),
                        }),
                        peer_rpc_versions: Some(versions),
                        max_frame_size: 4096,
                    }),
                    ..Default::default()
                }))
                .await
                .unwrap();
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        })
    }
}

// use the storage field numbers with a payload larger than the negotiated frame
#[derive(prost::Message)]
pub(super) struct GetObject {
    #[prost(string, tag = "2")]
    pub name: String,
}

#[derive(prost::Message)]
pub(super) struct Object {
    #[prost(string, tag = "1")]
    pub name: String,
}

struct Storage;
impl UnaryService<GetObject> for Storage {
    type Response = Object;
    type Future = BoxFuture<'static, Result<Response<Object>, Status>>;

    fn call(&mut self, request: Request<GetObject>) -> Self::Future {
        Box::pin(async move {
            let name = request.into_inner().name;
            assert_eq!(name, "x".repeat(9000));
            Ok(Response::new(Object { name }))
        })
    }
}

pub(super) async fn start() -> (SocketAddr, SocketAddr, mpsc::Receiver<()>) {
    let handshaker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoints = (
        handshaker.local_addr().unwrap(),
        backend.local_addr().unwrap(),
    );
    tokio::spawn(async move {
        let (io, _) = handshaker.accept().await.unwrap();
        let service = service_fn(|request: http::Request<_>| async move {
            assert_eq!(
                request.uri().path(),
                "/grpc.gcp.HandshakerService/DoHandshake"
            );
            assert!(!request.headers().contains_key("authorization"));
            Ok::<_, Infallible>(
                Grpc::new(ProstCodec::default())
                    .streaming(Handshake, request)
                    .await,
            )
        });
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(io), service)
            .await;
    });
    let (tx, rx) = mpsc::channel(2);
    tokio::spawn(async move {
        let (mut io, _) = backend.accept().await.unwrap();
        let mut hello = [0; 5];
        io.read_exact(&mut hello).await.unwrap();
        assert_eq!(&hello, b"HELLO");
        let (mut relay, encrypted) = duplex(97);
        let (mut plain, h2) = duplex(71);
        tokio::spawn(async move {
            let mut alts = server(encrypted, &KEY);
            let _ = tokio::io::copy_bidirectional(&mut plain, &mut alts).await;
        });
        tokio::spawn(async move {
            let service = service_fn(move |request: http::Request<_>| {
                let tx = tx.clone();
                async move {
                    assert_eq!(request.uri().scheme_str(), Some("https"));
                    assert_eq!(request.uri().authority().unwrap(), "storage.googleapis.com");
                    assert_eq!(request.uri().path(), "/google.storage.v2.Storage/GetObject");
                    assert_eq!(request.headers()["authorization"], "Bearer bound");
                    tx.send(()).await.unwrap();
                    Ok::<_, Infallible>(
                        Grpc::new(ProstCodec::default())
                            .unary(Storage, request)
                            .await,
                    )
                }
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(h2), service)
                .await;
        });
        // deliver the first encrypted HTTP/2 SETTINGS with the last handshake byte
        let mut first = [0; 98];
        first[0] = b'!';
        let n = relay.read(&mut first[1..]).await.unwrap();
        assert!(n > 8);
        io.write_all(&first[..=n]).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut io, &mut relay).await;
    });
    (endpoints.0, endpoints.1, rx)
}

pub(super) const PATH: &str = "/google.storage.v2.Storage/GetObject";
