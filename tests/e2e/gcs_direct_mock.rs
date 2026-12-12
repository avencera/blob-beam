// the mock lives inside the library test build so a production caller cannot inject an ALTS backend
mod flow {
    use super::super::{
        Connection, Control, DirectPathEligibility, Live, Router, ads::Discovery, alts, record,
    };
    use super::{identity, mock};
    use crate::gcs::grpc::{
        Client, Pool, Sink,
        wire::{discovery as x, lookup as r, storage as s},
        write::{Progress, Window},
    };
    use crate::gcs::{GcsRoute, GcsSelection, GcsSnapshot, GcsTransportMode, Generation, Metrics};
    use crate::gcs_auth::{BearerAuth, alts::DefaultGce};
    use crate::source::GcsObject;
    use crate::{ByteRange, TransportConfig, checksum::Crc32c};
    use bytes::Bytes;
    use futures::future::BoxFuture;
    use hyper::{body::Incoming, server::conn::http2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use prost::Message;
    use std::{
        convert::Infallible,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::{OnceCell, mpsc},
        time::{Instant, timeout},
    };
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{
            ServerConfig,
            pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        },
    };
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{
        Request, Response, Status, Streaming,
        body::Body,
        server::{Grpc, StreamingService, UnaryService},
        transport::{Certificate, ClientTlsConfig, Endpoint},
    };
    use tonic_prost::ProstCodec;

    type Replies = ReceiverStream<Result<x::DiscoveryResponse, Status>>;
    const CERT: &[u8] = include_bytes!("../fixtures/gcs/localhost.pem");
    const DATA: &[u8] = b"storage payload";
    const ADDR: &str = "34.126.0.1:1234";

    fn fixture<T: Message + Default>(raw: &str, index: usize) -> T {
        let bytes = hex::decode(raw.lines().nth(index).unwrap()).unwrap();
        let msg = T::decode(bytes.as_slice()).unwrap();
        assert_eq!(msg.encoded_len(), bytes.len());
        T::decode(msg.encode_to_vec().as_slice()).unwrap()
    }

    fn reply(index: usize) -> x::DiscoveryResponse {
        let mut reply: x::DiscoveryResponse =
            fixture(include_str!("../fixtures/gcs/ads.hex"), index);
        if matches!(index, 2 | 5) {
            let resource = &mut reply.resources[0];
            let mut eds = x::ClusterLoadAssignment::decode(&*resource.value).unwrap();
            assert_eq!(eds.endpoints.len(), 5);
            for group in &mut eds.endpoints {
                let socket = group.lb_endpoints[0]
                    .endpoint
                    .as_mut()
                    .unwrap()
                    .address
                    .as_mut()
                    .unwrap()
                    .socket_address
                    .as_mut()
                    .unwrap();
                assert!(socket.address.starts_with("198.51.100."));
                socket.address = "34.126.0.1".into();
                socket.port_value = 1234;
            }
            resource.value = eds.encode_to_vec();
        }
        reply
    }

    #[derive(Clone)]
    // one scripted ADS stream per fixture
    struct Ads(
        mpsc::UnboundedSender<x::DiscoveryRequest>,
        Arc<std::sync::Mutex<Option<Replies>>>,
    );

    impl StreamingService<x::DiscoveryRequest> for Ads {
        type Response = x::DiscoveryResponse;
        type ResponseStream = ReceiverStream<Result<Self::Response, Status>>;
        type Future = BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;
        fn call(&mut self, req: Request<Streaming<x::DiscoveryRequest>>) -> Self::Future {
            let requests = self.0.clone();
            let replies = self.1.lock().unwrap().take().unwrap();
            tokio::spawn(async move {
                let mut input = req.into_inner();
                while let Ok(Some(msg)) = input.message().await {
                    if requests.send(msg).is_err() {
                        break;
                    }
                }
            });
            Box::pin(async move { Ok(Response::new(replies)) })
        }
    }

    #[derive(Default)]
    struct Log {
        lookups: AtomicUsize,
        writes: AtomicUsize,
        stale: tokio::sync::Notify,
        reject_bound: AtomicBool,
        reject_ordinary: AtomicBool,
        locations: AtomicUsize,
        compositions: AtomicUsize,
        fail_read: AtomicBool,
        lost: AtomicBool,
        miss: AtomicBool,
    }

    struct Rls(Arc<Log>);
    impl UnaryService<r::RouteLookupRequest> for Rls {
        type Response = r::RouteLookupResponse;
        type Future = BoxFuture<'static, Result<Response<Self::Response>, Status>>;
        fn call(&mut self, req: Request<r::RouteLookupRequest>) -> Self::Future {
            let log = self.0.clone();
            Box::pin(async move {
                let r = req.into_inner();
                log.lookups.fetch_add(1, Ordering::Relaxed);
                assert_eq!(r.target_type, "grpc");
                assert_eq!(r.key_map["service"], "google.storage.v2.Storage");
                assert_eq!(r.key_map["<ref-14>"], "storage.googleapis.com");
                let method = &r.key_map["method"];
                let bidi = method == "BidiWriteObject";
                assert_eq!(
                    r.key_map["x-goog-request-params"],
                    if bidi {
                        "bucket=projects/_/buckets/bucket"
                    } else {
                        "bucket=projects%2F_%2Fbuckets%2Fbucket"
                    }
                );
                if r.reason() == r::Reason::Stale {
                    assert_eq!(r.stale_header_data, method.as_str());
                    log.stale.notify_one()
                } else {
                    assert_eq!(r.reason(), r::Reason::Miss)
                }
                if log.miss.load(Ordering::Relaxed) {
                    return Err(Status::unavailable("lookup failed"));
                }
                let mut response: r::RouteLookupResponse =
                    fixture(include_str!("../fixtures/gcs/rls.hex"), usize::from(!bidi));
                assert_eq!(response.targets.len(), 2);
                response.header_data = method.clone();
                Ok(Response::new(response))
            })
        }
    }

    fn object() -> s::Object {
        s::Object {
            name: "file".into(),
            bucket: "projects/_/buckets/bucket".into(),
            generation: 7,
            size: DATA.len() as i64,
            checksums: Some(s::ObjectChecksums {
                crc32c: Some(Crc32c::of(DATA).value()),
            }),
            ..Default::default()
        }
    }

    struct Location(Arc<Log>);

    impl UnaryService<s::GetBucketRequest> for Location {
        type Response = s::Bucket;
        type Future = BoxFuture<'static, Result<Response<Self::Response>, Status>>;

        fn call(&mut self, req: Request<s::GetBucketRequest>) -> Self::Future {
            self.0.locations.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                if req
                    .metadata()
                    .get("x-goog-request-params")
                    .and_then(|v| v.to_str().ok())
                    != Some("bucket=projects%2F_%2Fbuckets%2Fbucket")
                {
                    return Err(Status::invalid_argument("missing bucket routing key"));
                }
                assert_eq!(req.get_ref().name, "projects/_/buckets/bucket");
                Ok(Response::new(s::Bucket {
                    name: req.into_inner().name,
                    location: "US-CENTRAL1".into(),
                    storage_class: "STANDARD".into(),
                    ..Default::default()
                }))
            })
        }
    }

    struct Read;
    impl UnaryService<s::ReadObjectRequest> for Read {
        type Response = s::ReadObjectResponse;
        type Future = BoxFuture<'static, Result<Response<Self::Response>, Status>>;
        fn call(&mut self, req: Request<s::ReadObjectRequest>) -> Self::Future {
            Box::pin(async move {
                assert_eq!(req.get_ref().if_generation_match, Some(7));
                let size = DATA.len() as i64;
                Ok(Response::new(s::ReadObjectResponse {
                    metadata: Some(object()),
                    content_range: Some(s::ContentRange {
                        start: 0,
                        end: size,
                        complete_length: size,
                    }),
                    checksummed_data: Some(s::ChecksummedData {
                        content: Bytes::from_static(DATA),
                        crc32c: Some(Crc32c::of(DATA).value()),
                    }),
                    object_checksums: None,
                }))
            })
        }
    }

    struct Write(Arc<Log>);
    impl StreamingService<s::BidiWriteObjectRequest> for Write {
        type Response = s::WriteResponse;
        type ResponseStream = tokio_stream::Once<Result<Self::Response, Status>>;
        type Future = BoxFuture<'static, Result<Response<Self::ResponseStream>, Status>>;
        fn call(&mut self, req: Request<Streaming<s::BidiWriteObjectRequest>>) -> Self::Future {
            let log = self.0.clone();
            Box::pin(async move {
                let mut stream = req.into_inner();
                let msg = stream.message().await?.unwrap();
                assert!(msg.finish_write);
                assert_eq!(msg.checksummed_data.unwrap().content.as_ref(), DATA);
                assert!(stream.message().await?.is_none());
                log.writes.fetch_add(1, Ordering::Relaxed);
                if log.lost.load(Ordering::Relaxed) {
                    return Err(Status::unavailable("lost write response"));
                }
                Ok(Response::new(tokio_stream::once(Ok(s::WriteResponse {
                    write_status: Some(s::WriteStatus::Resource(Box::new(object()))),
                }))))
            })
        }
    }

    async fn storage(
        req: http::Request<Incoming>,
        log: Arc<Log>,
        direct: bool,
    ) -> http::Response<Body> {
        let method = req.uri().path().rsplit('/').next().unwrap().to_string();
        if direct {
            assert_eq!(req.headers()["authorization"], "Bearer bound");
            assert_eq!(req.headers()["x-google-rls-data"], method.as_str());
            if log.reject_bound.load(Ordering::Relaxed) {
                return Status::unauthenticated("refused").into_http::<Body>();
            }
            if method == "ReadObject" && log.fail_read.load(Ordering::Relaxed) {
                return Status::unavailable("read lost").into_http::<Body>();
            }
        } else {
            if log.reject_ordinary.load(Ordering::Relaxed) {
                if req.headers()["authorization"] == "Bearer ordinary" {
                    return Status::unauthenticated("expired").into_http::<Body>();
                }
                assert_eq!(req.headers()["authorization"], "Bearer replacement");
            } else {
                assert_eq!(req.headers()["authorization"], "Bearer ordinary");
            }
            assert!(!req.headers().contains_key("x-google-rls-data"));
        }
        match method.as_str() {
            "ReadObject" => Grpc::new(ProstCodec::default()).unary(Read, req).await,
            "BidiWriteObject" => {
                Grpc::new(ProstCodec::default())
                    .streaming(Write(log), req)
                    .await
            }
            "ComposeObject" => {
                log.compositions.fetch_add(1, Ordering::Relaxed);
                Status::permission_denied("test").into_http::<Body>()
            }
            _ => panic!("unexpected storage method"),
        }
    }

    async fn tls(log: Arc<Log>, ads: Ads) -> Endpoint {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Endpoint::from_shared(format!("https://{}", listener.local_addr().unwrap()))
            .unwrap()
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("localhost")
                    .ca_certificate(Certificate::from_pem(CERT)),
            )
            .unwrap();
        let mut config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_slice(CERT).unwrap()],
                PrivateKeyDer::from_pem_slice(include_bytes!("../fixtures/cf-test-pkcs8.pem"))
                    .unwrap(),
            )
            .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(config));
        tokio::spawn(async move {
            while let Ok((io, _)) = listener.accept().await {
                let (log, ads, acceptor) = (log.clone(), ads.clone(), acceptor.clone());
                tokio::spawn(async move {
                    let io = acceptor.accept(io).await.unwrap();
                    let svc = service_fn(move |req: http::Request<Incoming>| {
                        let (log, ads) = (log.clone(), ads.clone());
                        async move {
                            if !log.reject_ordinary.load(Ordering::Relaxed) {
                                assert_eq!(req.headers()["authorization"], "Bearer ordinary");
                            }
                            assert!(!req.headers().contains_key("x-google-rls-data"));
                            let response = match req.uri().path() {
                                x::PATH => {
                                    Grpc::new(ProstCodec::default()).streaming(ads, req).await
                                }
                                r::PATH => {
                                    Grpc::new(ProstCodec::default()).unary(Rls(log), req).await
                                }
                                "/google.storage.v2.Storage/GetBucket" => {
                                    Grpc::new(ProstCodec::default())
                                        .unary(Location(log), req)
                                        .await
                                }
                                _ => storage(req, log, false).await,
                            };
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(io), svc)
                        .await;
                });
            }
        });
        endpoint
    }

    async fn backend(eligible: &DirectPathEligibility, log: Arc<Log>) -> Connection {
        let handshaker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = backend.local_addr().unwrap();
        let config = alts::test_support::local(handshaker.local_addr().unwrap(), mock::ACCOUNT);
        tokio::spawn(async move {
            let (io, _) = handshaker.accept().await.unwrap();
            let svc = service_fn(|req| async move {
                Ok::<_, Infallible>(
                    Grpc::new(ProstCodec::default())
                        .streaming(mock::Handshake, req)
                        .await,
                )
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(io), svc)
                .await;
        });
        tokio::spawn(async move {
            let (mut io, _) = backend.accept().await.unwrap();
            let mut hello = [0; 5];
            io.read_exact(&mut hello).await.unwrap();
            assert_eq!(&hello, b"HELLO");
            io.write_all(b"!").await.unwrap();
            let svc = service_fn(move |req| {
                let log = log.clone();
                async move { Ok::<_, Infallible>(storage(req, log, true).await) }
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(
                    TokioIo::new(record::test_support::server(io, &mock::KEY)),
                    svc,
                )
                .await;
        });
        let channel = eligible.dial(addr, config).await.unwrap().channel;
        Connection {
            opened: Instant::now(),
            channel: OnceCell::new_with(Some(channel)),
        }
    }

    struct Fixture {
        client: Client,
        log: Arc<Log>,
        metrics: Metrics,
        requests: mpsc::UnboundedReceiver<x::DiscoveryRequest>,
        replies: mpsc::Sender<Result<x::DiscoveryResponse, Status>>,
    }

    impl Fixture {
        async fn new(strict: bool) -> Self {
            let (provider, _) = identity(true, "Google").await;
            let eligible =
                DirectPathEligibility::admit(DefaultGce::selected(&provider), "Google", |_| None)
                    .await
                    .unwrap();
            let log = Arc::<Log>::default();
            let (tx, requests) = mpsc::unbounded_channel();
            let (replies, rx) = mpsc::channel(16);
            let endpoint = tls(
                log.clone(),
                Ads(
                    tx,
                    Arc::new(std::sync::Mutex::new(Some(ReceiverStream::new(rx)))),
                ),
            )
            .await;
            let metrics = Metrics::default();
            let control = Control {
                ads: endpoint.connect_lazy(),
                rls: endpoint.connect_lazy(),
                provider: DefaultGce::selected(&provider).unwrap(),
                metrics: metrics.clone(),
                ipv6: false,
                channels: 8,
            };
            let router = Router {
                control: control.clone(),
                live: OnceCell::new(),
                regions: Default::default(),
                connections: Default::default(),
                max_age: None,
            };
            assert_eq!(
                control.region(&"bucket".parse().unwrap()).await.as_deref(),
                Some("US-CENTRAL1")
            );
            router.connections.lock().await.insert(
                ADDR.parse().unwrap(),
                Arc::new(backend(&eligible, log.clone()).await),
            );
            let discovery = Discovery::start(control, eligible.zone.clone());
            assert!(
                router
                    .live
                    .set(Live {
                        discovery: discovery.into(),
                        eligible
                    })
                    .is_ok()
            );
            let cfg = TransportConfig {
                connections: 1.try_into().unwrap(),
                gcs_transport: if strict {
                    GcsTransportMode::GrpcDirectPath
                } else {
                    GcsTransportMode::Grpc
                },
                ..Default::default()
            };
            let pool = Arc::new(Pool::from_endpoint(metrics.clone(), &cfg, endpoint));
            let client = Client {
                pool,
                auth: Some(BearerAuth::Provider(provider)),
                direct: Some(Arc::new(router)),
            };
            Self {
                client,
                log,
                metrics,
                requests,
                replies,
            }
        }
        async fn update(&mut self, msg: x::DiscoveryResponse) -> x::DiscoveryRequest {
            let ty = msg.type_url.clone();
            let nonce = msg.nonce.clone();
            self.replies.send(Ok(msg)).await.unwrap();
            loop {
                let req = self.requests.recv().await.unwrap();
                if req.type_url == ty && req.response_nonce == nonce {
                    return req;
                }
            }
        }
        async fn setup(&mut self) {
            let first = self.requests.recv().await.unwrap();
            assert!(first.resource_names[0].ends_with("/storage.googleapis.com"));
            let node = first.node.unwrap();
            assert_eq!(node.locality.unwrap().zone, "us-central1-a");
            assert_eq!(node.client_features.len(), 2);
            for i in [0, 1, 2, 3] {
                let ack = self.update(reply(i)).await;
                assert!(ack.error_detail.is_none(), "rejected fixture {i}");
                assert_eq!(ack.version_info, reply(i).version_info);
            }
        }
        async fn resolve(&mut self) {
            loop {
                let req = self.requests.recv().await.unwrap();
                if req.resource_names.iter().any(|s| s.ends_with("/<ref-161>")) {
                    break;
                }
            }
            for i in [4, 5] {
                assert!(self.update(reply(i)).await.error_detail.is_none())
            }
        }
    }

    async fn write(client: Client) -> bool {
        publish(client, Some(0)).await
    }

    async fn publish(client: Client, guard: Option<i64>) -> bool {
        let Ok(mut write) = client
            .begin(
                &"bucket".parse().unwrap(),
                s::WriteObjectSpec {
                    resource: Some(object()),
                    if_generation_match: guard,
                    ..Default::default()
                },
                false,
            )
            .await
        else {
            return false;
        };
        let window = Window {
            first: 0,
            data: Bytes::from_static(DATA),
            finish: Some(Crc32c::of(DATA)),
        };
        matches!(write.send(&window,Arc::new(|_|{}),None,&mut 0).await,Ok(Some(Progress::Complete(o))) if o.generation==7)
    }

    async fn read(client: &Client) -> Vec<u8> {
        let snapshot = GcsSnapshot {
            identity: GcsObject {
                bucket: "bucket".parse().unwrap(),
                object: "file".parse().unwrap(),
            },
            generation: Generation::try_from(7u64).unwrap(),
            stored_size: DATA.len() as u64,
            crc32c: Crc32c::of(DATA),
            encoding: None,
            metadata: Default::default(),
        };
        let mut buf = Vec::new();
        assert!(
            client
                .read(
                    GcsTransportMode::Grpc,
                    &snapshot,
                    &GcsSelection::Current,
                    ByteRange::new(0, DATA.len() as u64 - 1).unwrap(),
                    Sink::Memory(&mut buf)
                )
                .await
                .is_ok()
        );
        buf
    }

    #[tokio::test]
    async fn stalled_ads_is_cached_then_retried() {
        let mut f = Fixture::new(false).await;
        let bucket = "bucket".parse().unwrap();
        let router = f.client.direct.as_ref().unwrap();
        let attempt = || {
            router.select(
                &bucket,
                "ReadObject",
                "bucket=projects%2F_%2Fbuckets%2Fbucket",
                false,
            )
        };
        assert!(attempt().await.is_none());
        assert!(
            timeout(Duration::from_millis(100), attempt())
                .await
                .expect("second discovery stalled")
                .is_none()
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::time::resume();
        f.setup().await;
        let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
        assert!(ok);
        assert_eq!(f.metrics.snapshot().direct_path_alts.write_rpcs, 1);
        assert_eq!(f.log.locations.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn strict_timeout_can_retry_without_tls_cooldown() {
        let mut f = Fixture::new(true).await;
        let router = f.client.direct.clone().unwrap();
        let bucket = "bucket".parse().unwrap();
        let pending = router.select(&bucket, "ReadObject", "unused", true);
        tokio::pin!(pending);
        assert!(
            timeout(Duration::from_millis(100), &mut pending)
                .await
                .is_err()
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(13)).await;
        assert!(pending.await.is_none());
        tokio::time::resume();
        f.setup().await;
        let (ok, ()) = tokio::join!(write(f.client.clone()), async {
            let _ = timeout(Duration::from_secs(2), f.resolve()).await;
        });
        assert!(ok);
        assert_eq!(f.metrics.snapshot().direct_path_alts.write_rpcs, 1);
    }

    #[tokio::test]
    async fn credential_rejection_backs_off_even_after_eds_rotation() {
        let mut f = Fixture::new(false).await;
        f.setup().await;
        f.log.reject_bound.store(true, Ordering::Relaxed);
        let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
        assert!(ok);
        let mut update = reply(5);
        update.nonce = "new".into();
        assert!(f.update(update).await.error_detail.is_none());
        assert!(write(f.client.clone()).await);
        assert_eq!(f.metrics.snapshot().direct_path_alts.write_rpcs, 1);
        assert_eq!(f.metrics.snapshot().grpc_tls.write_rpcs, 2);
    }

    #[tokio::test]
    async fn tls_can_refresh_after_direct_credential_rejection() {
        let mut f = Fixture::new(false).await;
        f.setup().await;
        f.log.reject_bound.store(true, Ordering::Relaxed);
        f.log.reject_ordinary.store(true, Ordering::Relaxed);
        let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
        assert!(ok);
        assert_eq!(f.metrics.snapshot().grpc_tls.write_rpcs, 2);
        assert_eq!(f.log.writes.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn unguarded_compose_never_crosses_the_failover_boundary() {
        let mut f = Fixture::new(false).await;
        f.setup().await;
        f.log.reject_bound.store(true, Ordering::Relaxed);
        let client = f.client.clone();
        let bucket = "bucket".parse().unwrap();
        let (result, ()) = tokio::join!(
            client.compose(&bucket, s::ComposeObjectRequest::default()),
            f.resolve()
        );
        assert!(result.is_err());
        assert_eq!(f.metrics.snapshot().bound_calls, 1);
        assert_eq!(f.log.compositions.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn rejected_bound_credentials_use_tls_only_when_permitted() {
        for (strict, guard) in [(false, Some(0)), (true, Some(0)), (false, None)] {
            let mut f = Fixture::new(strict).await;
            f.setup().await;
            f.log.reject_bound.store(true, Ordering::Relaxed);
            let (ok, ()) = tokio::join!(publish(f.client.clone(), guard), f.resolve());
            let allowed = !strict && guard.is_some();
            assert_eq!(ok, allowed);
            assert_eq!(f.metrics.snapshot().direct_path_alts.write_rpcs, 1);
            assert_eq!(f.metrics.snapshot().grpc_tls.write_rpcs, u64::from(allowed));
            assert_eq!(f.log.writes.load(Ordering::Relaxed), usize::from(allowed));
        }
    }

    #[tokio::test]
    async fn strict_queued_write_reselects_after_eds_change() {
        let mut f = Fixture::new(true).await;
        f.setup().await;
        let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
        assert!(ok);
        let slot = f.client.pool.data_permit().await;
        let pending = write(f.client.clone());
        tokio::pin!(pending);
        assert!(
            timeout(Duration::from_millis(30), &mut pending)
                .await
                .is_err()
        );
        let mut update = reply(5);
        update.nonce = "rotation".into();
        assert!(f.update(update).await.error_detail.is_none());
        drop(slot);
        assert!(pending.await);
        assert_eq!(f.metrics.snapshot().direct_path_alts.write_rpcs, 2);
        assert_eq!(f.metrics.snapshot().grpc_tls.write_rpcs, 0);
    }

    #[tokio::test]
    async fn captured_route_rotation_nack_and_no_write_replay() {
        timeout(Duration::from_secs(10), async {
            let mut f = Fixture::new(false).await;
            f.setup().await;
            let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
            assert!(ok);
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(f.log.lookups.load(Ordering::Relaxed), 2);
            let counts = f.metrics.snapshot();
            assert_eq!(counts.direct_path_alts.write_bytes, DATA.len() as u64);
            assert_eq!(counts.direct_path_alts.read_bytes, 2 * DATA.len() as u64);
            assert_eq!(counts.grpc_tls.read_bytes, 0);
            f.log.lost.store(true, Ordering::Relaxed);
            assert!(!write(f.client.clone()).await);
            assert_eq!(f.log.writes.load(Ordering::Relaxed), 2);
            f.log.lost.store(false, Ordering::Relaxed);
            let mut bad = reply(4);
            bad.nonce = "unsupported".into();
            let raw = &mut bad.resources[0].value;
            let mut cluster = x::Cluster::decode(&**raw).unwrap();
            cluster.load_balancing_policy.as_mut().unwrap().policies[0]
                .typed_extension_config
                .as_mut()
                .unwrap()
                .typed_config
                .as_mut()
                .unwrap()
                .type_url = "type.googleapis.com/unknown".into();
            *raw = cluster.encode_to_vec();
            let nack = f.update(bad).await;
            assert_eq!(nack.error_detail.unwrap().code, 3);
            assert_eq!(nack.version_info, reply(4).version_info);
            assert!(write(f.client.clone()).await);
            assert_eq!(f.metrics.snapshot().grpc_tls.write_rpcs, 1);
            let mut good = reply(4);
            good.nonce = "supported".into();
            assert!(f.update(good).await.error_detail.is_none());
            let mut unhealthy = reply(5);
            unhealthy.nonce = "health".into();
            let raw = &mut unhealthy.resources[0].value;
            let mut eds = x::ClusterLoadAssignment::decode(&**raw).unwrap();
            for group in &mut eds.endpoints {
                group.lb_endpoints[0].health_status = x::HealthStatus::Unhealthy as i32
            }
            *raw = eds.encode_to_vec();
            assert!(f.update(unhealthy).await.error_detail.is_none());
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(f.metrics.snapshot().grpc_tls.read_rpcs, 1);
            let mut restored = reply(5);
            restored.nonce = "restored".into();
            assert!(f.update(restored).await.error_detail.is_none());
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(f.metrics.snapshot().direct_path_alts.read_rpcs, 3);
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn stale_refresh_expiry_and_pinned_read_failover() {
        let mut f = Fixture::new(false).await;
        timeout(Duration::from_secs(5), async {
            f.setup().await;
            let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
            assert!(ok);
        })
        .await
        .unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(291)).await;
        tokio::time::resume();
        assert!(write(f.client.clone()).await);
        timeout(Duration::from_secs(2), f.log.stale.notified())
            .await
            .unwrap();
        assert_eq!(f.metrics.snapshot().direct_path_alts.write_rpcs, 2);
        f.log.fail_read.store(true, Ordering::Relaxed);
        assert_eq!(read(&f.client).await, DATA);
        assert_eq!(f.metrics.snapshot().grpc_tls.read_bytes, DATA.len() as u64);
        assert_eq!(f.metrics.snapshot().direct_path_alts.read_rpcs, 1);
        let mut msg = reply(5);
        msg.nonce = "expires".into();
        let inner = msg.resources.pop().unwrap();
        let name = x::ClusterLoadAssignment::decode(&*inner.value)
            .unwrap()
            .cluster_name;
        let wrapped = x::Resource {
            name,
            resource: Some(inner),
            ttl: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
        };
        msg.resources.push(prost_types::Any {
            type_url: "type.googleapis.com/envoy.service.discovery.v3.Resource".into(),
            value: wrapped.encode_to_vec(),
        });
        assert!(
            timeout(Duration::from_secs(2), f.update(msg))
                .await
                .unwrap()
                .error_detail
                .is_none()
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::resume();
        assert!(write(f.client.clone()).await);
        assert_eq!(f.metrics.snapshot().grpc_tls.write_rpcs, 1);
    }

    #[tokio::test]
    async fn lookup_default_only_permits_tls_in_preferred_mode() {
        timeout(Duration::from_secs(10), async {
            for strict in [false, true] {
                let mut f = Fixture::new(strict).await;
                f.setup().await;
                f.log.miss.store(true, Ordering::Relaxed);
                assert_eq!(write(f.client.clone()).await, !strict);
                assert_eq!(f.log.writes.load(Ordering::Relaxed), usize::from(!strict));
                assert_eq!(
                    f.metrics.snapshot().last_route,
                    (!strict).then_some(GcsRoute::GrpcTls)
                );
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn late_unsubscribed_cds_and_eds_replies_keep_healthy_routes() {
        timeout(Duration::from_secs(10), async {
            let mut f = Fixture::new(true).await;
            f.setup().await;
            let (ok, ()) = tokio::join!(write(f.client.clone()), f.resolve());
            assert!(ok);
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(f.metrics.snapshot().direct_path_alts.read_rpcs, 1);

            // late CDS reply carrying an evicted bare cluster and an evicted TTL heartbeat
            let mut stale_cds = reply(4);
            stale_cds.nonce = "late-cds".into();
            let mut evicted_cluster = x::Cluster::decode(&*stale_cds.resources[0].value).unwrap();
            evicted_cluster.name = format!("{}-evicted", evicted_cluster.name);
            let evicted_name = evicted_cluster.name.clone();
            stale_cds.resources.insert(
                0,
                prost_types::Any {
                    type_url: stale_cds.resources[0].type_url.clone(),
                    value: evicted_cluster.encode_to_vec(),
                },
            );
            stale_cds.resources.push(prost_types::Any {
                type_url: "type.googleapis.com/envoy.service.discovery.v3.Resource".into(),
                value: x::Resource {
                    name: format!("{evicted_name}-ttl"),
                    resource: None,
                    ttl: Some(prost_types::Duration {
                        seconds: 60,
                        nanos: 0,
                    }),
                }
                .encode_to_vec(),
            });
            assert!(f.update(stale_cds).await.error_detail.is_none());
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(f.metrics.snapshot().direct_path_alts.read_rpcs, 2);

            // late EDS reply carrying only an evicted ClusterLoadAssignment
            let mut stale_eds = reply(5);
            stale_eds.nonce = "late-eds".into();
            let mut evicted_eds =
                x::ClusterLoadAssignment::decode(&*stale_eds.resources[0].value).unwrap();
            evicted_eds.cluster_name = format!("{}-evicted", evicted_eds.cluster_name);
            stale_eds.resources[0].value = evicted_eds.encode_to_vec();
            assert!(f.update(stale_eds).await.error_detail.is_none());
            assert_eq!(read(&f.client).await, DATA);
            assert_eq!(f.metrics.snapshot().direct_path_alts.read_rpcs, 3);
            assert_eq!(f.metrics.snapshot().grpc_tls.read_rpcs, 0);
        })
        .await
        .unwrap()
    }
}
