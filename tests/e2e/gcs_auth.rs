//! GCS auth end to end: service account and user credentials against a mock token endpoint,
//! the metadata server probe, single-flight refresh, the one `401` retry on reads and writes,
//! unsigned fallback, redirect stripping and secret redaction

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use blob_beam::cloudfront::CloudFrontSigner;
use blob_beam::engine::{DownloadJob, Verification};
use blob_beam::gcs_auth::{
    BearerAuth, CredentialsFile, GcsTokenProvider, MetadataProbe, MetadataServer, TokenEndpoint,
};
use blob_beam::retry::AttemptError;
use blob_beam::source::{Auth, BearerToken, RemoteObject};
use blob_beam::transport::{ObjectReply, Transport, WriteBody, WriteMethod, WriteRequest};
use blob_beam::types::RedactedUrl;
use bytes::Bytes;
use serde_json::json;

use crate::mock_gcp::{CLIENT_ID, CLIENT_SECRET, METADATA_PATH, MockGcp, REFRESH_TOKEN, SA_EMAIL};
use crate::mock_s3::{Fault, MockS3, Op};
use crate::server::{Reply, TestServer};
use crate::stage::{KEY_PAIR, fixture};
use crate::support::{CHUNK, config, data, fetcher, transport_config};
use crate::write::REGION;

fn key_pem() -> String {
    std::fs::read_to_string(fixture("cf-test-pkcs8.pem")).unwrap()
}

fn public_key() -> Vec<u8> {
    CloudFrontSigner::from_pem(&key_pem(), KEY_PAIR.parse().unwrap())
        .unwrap()
        .public_key_der()
        .to_vec()
}

async fn gcp() -> MockGcp {
    MockGcp::start(public_key()).await
}

fn endpoint(gcp: &MockGcp) -> TokenEndpoint {
    TokenEndpoint::insecure_http(&gcp.token_url()).unwrap()
}

fn service_account(gcp: &MockGcp) -> GcsTokenProvider {
    let json = json!({
        "type": "service_account",
        "private_key_id": "kid-1",
        "private_key": key_pem(),
        "client_email": SA_EMAIL,
    })
    .to_string();
    let credentials = CredentialsFile::from_json(&json)
        .unwrap()
        .with_token_endpoint(endpoint(gcp));
    GcsTokenProvider::from_credentials(credentials).unwrap()
}

fn user(gcp: &MockGcp, refresh_token: &str) -> GcsTokenProvider {
    let json = json!({
        "type": "authorized_user",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "refresh_token": refresh_token,
    })
    .to_string();
    let credentials = CredentialsFile::from_json(&json)
        .unwrap()
        .with_token_endpoint(endpoint(gcp));
    GcsTokenProvider::from_credentials(credentials).unwrap()
}

fn bearer(provider: GcsTokenProvider) -> Auth {
    Auth::Bearer(BearerAuth::Provider(provider))
}

fn object(server: &TestServer, path: &str, auth: Auth) -> RemoteObject {
    RemoteObject::new(RedactedUrl::parse(&server.url(path)).unwrap(), auth)
}

fn authorizations(server: &TestServer) -> Vec<Option<String>> {
    server
        .requests()
        .into_iter()
        .map(|request| request.headers.get("authorization").cloned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_service_account_signs_every_range_and_a_revoked_token_is_replaced_once() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    gcp.guard(&server);
    let body = data(6 * CHUNK as usize + 7, 90);
    server.put("/b/one.bin", body.clone(), Some("\"e1\""));
    server.put("/b/two.bin", body.clone(), Some("\"e2\""));
    let auth = bearer(service_account(&gcp));
    let (fetcher, _) = fetcher(config());
    let dir = tempfile::tempdir().unwrap();
    let download = |path: &str, name: &str| DownloadJob {
        object: object(&server, path, auth.clone()),
        dest: dir.path().join(name),
        verification: Verification::None,
        size: None,
        force: false,
    };

    fetcher
        .download(&download("/b/one.bin", "one"))
        .await
        .unwrap();
    assert_eq!(std::fs::read(dir.path().join("one")).unwrap(), body);
    assert_eq!(gcp.issued(), ["ya29.sa-1"]);
    let sent = authorizations(&server);
    assert!(sent.len() > 6, "a ranged download: {sent:?}");
    assert!(
        sent.iter()
            .all(|value| value.as_deref() == Some("Bearer ya29.sa-1")),
        "{sent:?}"
    );
    // the endpoint saw the JWT bearer grant, which it checked against the key
    let form = &gcp.requests_to("/token")[0].form;
    assert_eq!(
        form["grant_type"],
        "urn:ietf:params:oauth:grant-type:jwt-bearer"
    );

    // the server stops taking the token: the first refusal fetches a new one and the
    // download carries on with it
    gcp.revoke_all();
    server.clear_log();
    fetcher
        .download(&download("/b/two.bin", "two"))
        .await
        .unwrap();
    assert_eq!(std::fs::read(dir.path().join("two")).unwrap(), body);
    assert_eq!(gcp.issued(), ["ya29.sa-1", "ya29.sa-2"]);
    let sent = authorizations(&server);
    assert_eq!(sent[0].as_deref(), Some("Bearer ya29.sa-1"));
    assert!(
        sent[1..]
            .iter()
            .all(|value| value.as_deref() == Some("Bearer ya29.sa-2")),
        "{sent:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_refused_together_share_one_refresh() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    gcp.guard(&server);
    server.put("/b/small", "hello", None);
    let provider = service_account(&gcp);
    provider.token().await.unwrap();
    gcp.revoke_all();
    let (fetcher, _) = fetcher(config());
    let fetcher = Arc::new(fetcher);
    let target = object(&server, "/b/small", bearer(provider));
    let reads: Vec<_> = (0..32)
        .map(|_| {
            let (fetcher, target) = (fetcher.clone(), target.clone());
            tokio::spawn(async move { fetcher.fetch_bytes(&target, 1024).await })
        })
        .collect();
    for read in reads {
        let ObjectReply::Found(bytes) = read.await.unwrap().unwrap() else {
            panic!("not found");
        };
        assert_eq!(bytes, "hello");
    }
    assert_eq!(gcp.requests_to("/token").len(), 2);
    assert_eq!(gcp.issued(), ["ya29.sa-1", "ya29.sa-2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_callers_wait_on_one_token_request() {
    let gcp = gcp().await;
    gcp.set(|state| state.delay = Duration::from_millis(200));
    let provider = user(&gcp, REFRESH_TOKEN);
    let tokens = futures::future::join_all((0..100).map(|_| provider.token())).await;
    assert!(
        tokens
            .iter()
            .all(|token| token.as_ref().unwrap().expose() == "ya29.user-1")
    );
    assert_eq!(gcp.requests_to("/token").len(), 1);
    let form = &gcp.requests_to("/token")[0].form;
    assert_eq!(form["grant_type"], "refresh_token");
    assert_eq!(form["client_id"], CLIENT_ID);
    assert_eq!(form["client_secret"], CLIENT_SECRET);
    assert_eq!(form["refresh_token"], REFRESH_TOKEN);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_callers_share_a_failed_token_request_and_can_retry() {
    let gcp = gcp().await;
    gcp.set(|state| {
        state.delay = Duration::from_millis(100);
        state.token_failures = vec![(503, r#"{"error":"temporarily_unavailable"}"#.into())];
    });
    let provider = user(&gcp, REFRESH_TOKEN);
    let results = futures::future::join_all((0..100).map(|_| provider.token())).await;
    assert_eq!(gcp.requests_to("/token").len(), 1);
    let expected = results[0].as_ref().unwrap_err().to_string();
    assert!(expected.contains("503") && expected.contains("temporarily_unavailable"));
    for result in results {
        let error = result.unwrap_err();
        assert!(error.is_transient());
        assert_eq!(error.to_string(), expected);
    }
    assert_eq!(provider.token().await.unwrap().expose(), "ya29.user-1");
    assert_eq!(gcp.requests_to("/token").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_token_is_replaced_before_it_expires() {
    let gcp = gcp().await;
    // a two-second token is due for refresh halfway through
    gcp.set(|state| state.expires_in = 2);
    let provider = user(&gcp, REFRESH_TOKEN);
    let first = provider.token().await.unwrap();
    assert_eq!(provider.token().await.unwrap(), first);
    assert_eq!(gcp.requests_to("/token").len(), 1);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let second = provider.token().await.unwrap();
    assert_eq!(second.expose(), "ya29.user-2");
    assert_eq!(gcp.requests_to("/token").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn token_errors_never_echo_short_secrets() {
    let gcp = gcp().await;
    let short = "short-secret";
    let provider = user(&gcp, short);
    let error = provider.token().await.unwrap_err();
    assert!(error.to_string().contains("invalid_grant"));
    assert!(!format!("{error} {error:?}").contains(short));

    let body = json!({"error": short, "error_description": CLIENT_SECRET}).to_string();
    gcp.set(|state| state.token_failures = vec![(400, body)]);
    let error = provider.token().await.unwrap_err();
    let shown = format!("{error} {error:?}");
    assert!(shown.contains("400"));
    assert!(!shown.contains(short) && !shown.contains(CLIENT_SECRET));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_grant_fails_at_once_without_echoing_secrets() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    gcp.guard(&server);
    server.put("/b/x", "x", None);
    let wrong = "1//WRONGREFRESHSECRETabcdefghijklmnopqrstuvwxyz0123";
    let provider = user(&gcp, wrong);
    let err = provider.token().await.unwrap_err();
    assert!(!err.is_transient());
    let message = err.to_string();
    assert!(
        message.contains("400") && message.contains("invalid_grant"),
        "{message}"
    );
    assert!(!message.contains("WRONGREFRESH"), "{message}");

    // a download fails on the first attempt, and nothing secret reaches its report
    let (fetcher, _) = fetcher(config());
    let report = fetcher
        .fetch_bytes(&object(&server, "/b/x", bearer(provider.clone())), 64)
        .await
        .unwrap_err();
    let shown = format!("{report:#} {report:?} {provider:?}");
    for secret in ["WRONGREFRESH", CLIENT_SECRET, "assertion"] {
        assert!(!shown.contains(secret), "{secret} in {shown}");
    }
    assert_eq!(gcp.requests_to("/token").len(), 2);
    assert!(server.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn token_error_status_survives_an_oversized_or_truncated_body() {
    let gcp = gcp().await;
    gcp.set(|state| state.token_failures = vec![(503, "x".repeat(65537))]);
    let error = user(&gcp, REFRESH_TOKEN).token().await.unwrap_err();
    assert!(
        error.is_transient() && error.to_string().contains("503"),
        "{error}"
    );

    let server = TestServer::start().await;
    server.state.lock().unwrap().custom = Some(Arc::new(|_| {
        Some(
            Reply::new(403, "short")
                .header("Content-Length", "100")
                .header("Metadata-Flavor", "Google"),
        )
    }));
    let metadata = MetadataServer::new(&server.url("/")).unwrap();
    let error = GcsTokenProvider::metadata(metadata)
        .unwrap()
        .token()
        .await
        .unwrap_err();
    assert!(
        !error.is_transient() && error.to_string().contains("403"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_endpoint_outage_is_retried() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    gcp.guard(&server);
    server.put("/b/x", "payload", None);
    gcp.set(|state| state.token_failures = vec![(503, "{}".into())]);
    let (fetcher, _) = fetcher(config());
    let reply = fetcher
        .fetch_bytes(&object(&server, "/b/x", bearer(service_account(&gcp))), 64)
        .await
        .unwrap();
    assert!(matches!(reply, ObjectReply::Found(ref bytes) if bytes == "payload"));
    assert_eq!(gcp.requests_to("/token").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_token_the_server_keeps_refusing_is_replaced_once_then_fails() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    server.put("/b/x", "x", None);
    server.state.lock().unwrap().custom = Some(Arc::new(|_| {
        Some(Reply::new(
            401,
            "<Error><Code>AuthenticationRequired</Code></Error>",
        ))
    }));
    let (fetcher, _) = fetcher(config());
    let dir = tempfile::tempdir().unwrap();
    let job = DownloadJob {
        object: object(&server, "/b/x", bearer(service_account(&gcp))),
        dest: dir.path().join("x"),
        verification: Verification::None,
        size: None,
        force: false,
    };
    let report = fetcher.download(&job).await.unwrap_err();
    let shown = format!("{report:#}");
    assert!(shown.contains("401"), "{shown}");
    assert!(!shown.contains("ya29"), "{shown}");
    // one request, one refresh, one more request: never a loop
    assert_eq!(server.requests().len(), 2);
    assert_eq!(gcp.issued(), ["ya29.sa-1", "ya29.sa-2"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_static_token_the_server_refuses_is_not_retried() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    gcp.guard(&server);
    server.put("/b/x", "x", None);
    let provider = GcsTokenProvider::static_token(BearerToken::parse("ya29.static").unwrap());
    let (fetcher, _) = fetcher(config());
    let report = fetcher
        .fetch_bytes(&object(&server, "/b/x", bearer(provider)), 64)
        .await
        .unwrap_err();
    assert!(format!("{report:#}").contains("401"));
    assert_eq!(
        authorizations(&server),
        [Some("Bearer ya29.static".to_string())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_refused_for_a_stale_token_is_sent_once_more() {
    let gcp = gcp().await;
    let transport = Transport::new(transport_config()).unwrap();
    let url = RedactedUrl::parse(&format!("{}/upload/obj", gcp.base())).unwrap();
    let auth = bearer(service_account(&gcp));
    let put = || {
        transport.send_write(WriteRequest::new(
            WriteMethod::Put,
            &url,
            &auth,
            WriteBody::unsigned(Bytes::from_static(b"hello")),
        ))
    };
    assert_eq!(put().await.unwrap().status, 200);
    gcp.revoke_all();
    assert_eq!(put().await.unwrap().status, 200);
    let puts = gcp.requests_to("/upload/obj");
    let sent: Vec<(&str, usize)> = puts
        .iter()
        .map(|request| (request.headers["authorization"].as_str(), request.body_len))
        .collect();
    assert_eq!(
        sent,
        [
            ("Bearer ya29.sa-1", 5),
            ("Bearer ya29.sa-1", 5),
            ("Bearer ya29.sa-2", 5)
        ]
    );

    // a static token's 401 comes back as the response, sent once
    let fixed = bearer(GcsTokenProvider::static_token(
        BearerToken::parse("ya29.static").unwrap(),
    ));
    let response = transport
        .send_write(WriteRequest::new(
            WriteMethod::Put,
            &url,
            &fixed,
            WriteBody::unsigned(Bytes::from_static(b"hello")),
        ))
        .await
        .unwrap();
    assert_eq!(response.status, 401);
    assert_eq!(gcp.requests_to("/upload/obj").len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_401_after_headers_replays_the_entire_in_flight_body() {
    let gcp = gcp().await;
    let server = MockS3::start(None, REGION).await;
    server.fault(
        Op::PutObject,
        None,
        Fault::EarlyReply {
            after: 0,
            status: 401,
            pause: Duration::from_secs(2),
        },
        1,
    );
    let transport = Transport::new(transport_config()).unwrap();
    let url = RedactedUrl::parse(&format!("{}/bucket/obj", server.base())).unwrap();
    let auth = bearer(service_account(&gcp));
    let body = Bytes::from(data(16 << 20, 47));
    let sent = Arc::new(AtomicU64::new(0));
    let counter = sent.clone();
    let mut request = WriteRequest::new(
        WriteMethod::Put,
        &url,
        &auth,
        WriteBody::unsigned(body.clone()),
    );
    request.progress = Some(Arc::new(move |bytes| {
        counter.fetch_add(bytes, Ordering::Relaxed);
    }));
    assert_eq!(transport.send_write(request).await.unwrap().status, 200);
    let puts = server.requests();
    assert_eq!(puts.len(), 2);
    assert_eq!(puts[0].headers["authorization"], "Bearer ya29.sa-1");
    assert_eq!(puts[0].body_len, 0);
    assert_eq!(puts[1].headers["authorization"], "Bearer ya29.sa-2");
    assert_eq!(puts[1].body_len, body.len());
    let len = body.len() as u64;
    assert!((len + 1..2 * len).contains(&sent.load(Ordering::Relaxed)));
    assert!(server.object("/bucket/obj").unwrap().data == body);
}

#[tokio::test]
async fn a_failed_token_replacement_preserves_the_write_response() {
    let gcp = gcp().await;
    let provider = service_account(&gcp);
    provider.token().await.unwrap();
    gcp.revoke_all();
    gcp.set(|state| {
        state
            .token_failures
            .push((400, r#"{"error":"invalid_grant"}"#.into()))
    });
    let transport = Transport::new(transport_config()).unwrap();
    let url = RedactedUrl::parse(&format!("{}/upload/obj", gcp.base())).unwrap();
    let response = transport
        .send_write(WriteRequest::new(
            WriteMethod::Put,
            &url,
            &bearer(provider),
            WriteBody::unsigned(Bytes::from_static(b"hello")),
        ))
        .await
        .unwrap();
    assert_eq!(response.status, 401);
    assert_eq!(
        response.body,
        "<Error><Code>AuthenticationRequired</Code></Error>"
    );
    assert_eq!(response.header("connection"), Some("close"));
    assert!(matches!(response.into_error("PUT"), AttemptError::Fatal(_)));
    assert_eq!(gcp.requests_to("/upload/obj").len(), 1);
    assert_eq!(gcp.requests_to("/token").len(), 2);
}

#[tokio::test]
async fn a_write_401_remains_retryable_after_a_token_endpoint_outage() {
    let gcp = gcp().await;
    let provider = service_account(&gcp);
    provider.token().await.unwrap();
    gcp.revoke_all();
    gcp.set(|state| state.token_failures.push((503, "{}".into())));
    let transport = Transport::new(transport_config()).unwrap();
    let url = RedactedUrl::parse(&format!("{}/upload/obj", gcp.base())).unwrap();
    let auth = bearer(provider);
    let put = || {
        transport.send_write(WriteRequest::new(
            WriteMethod::Put,
            &url,
            &auth,
            WriteBody::unsigned(Bytes::from_static(b"hello")),
        ))
    };
    let response = put().await.unwrap();
    assert_eq!(response.status, 401);
    assert_eq!(gcp.requests_to("/upload/obj").len(), 1);
    assert!(
        matches!(response.into_error("PUT"), AttemptError::Transient { reason, .. } if reason.contains("503"))
    );
    assert_eq!(put().await.unwrap().status, 200);
    assert_eq!(gcp.requests_to("/upload/obj").len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_metadata_server_is_asked_once_on_first_use() {
    let gcp = gcp().await;
    let server = TestServer::start().await;
    gcp.guard(&server);
    server.put("/b/x", "from-gce", None);
    let probe = MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
    let target = object(
        &server,
        "/b/x",
        Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe.clone())),
    );
    assert!(
        gcp.requests_to(METADATA_PATH).is_empty(),
        "nothing asked yet"
    );

    let (fetcher, _) = fetcher(config());
    let fetcher = Arc::new(fetcher);
    let reads: Vec<_> = (0..16)
        .map(|_| {
            let (fetcher, target) = (fetcher.clone(), target.clone());
            tokio::spawn(async move { fetcher.fetch_bytes(&target, 64).await })
        })
        .collect();
    for read in reads {
        assert!(matches!(
            read.await.unwrap().unwrap(),
            ObjectReply::Found(_)
        ));
    }
    let asked = gcp.requests_to(METADATA_PATH);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].headers["metadata-flavor"], "Google");
    assert!(
        authorizations(&server)
            .iter()
            .all(|value| value.as_deref() == Some("Bearer ya29.meta-1"))
    );

    // a revoked metadata token is replaced from the metadata server
    gcp.revoke_all();
    assert!(matches!(
        fetcher.fetch_bytes(&target, 64).await.unwrap(),
        ObjectReply::Found(_)
    ));
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 2);
}

#[tokio::test]
async fn a_missing_metadata_account_after_expiry_restores_unsigned_downloads() {
    let gcp = gcp().await;
    gcp.set(|state| state.expires_in = 60);
    let metadata = MetadataServer::new(&gcp.base()).unwrap();
    let probe = MetadataProbe::new(metadata.clone());
    let server = TestServer::start().await;
    server.put("/public/x", "open", None);
    let target = object(
        &server,
        "/public/x",
        Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe.clone())),
    );
    let (fetcher, _) = fetcher(config());
    let download = || fetcher.fetch_bytes(&target, 64);
    let advance = |seconds| async move {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    };
    assert!(matches!(download().await.unwrap(), ObjectReply::Found(_)));
    advance(31).await;
    gcp.set(|state| state.metadata_status = 404);
    assert!(matches!(download().await.unwrap(), ObjectReply::Found(_)));
    advance(30).await;
    assert!(matches!(download().await.unwrap(), ObjectReply::Found(ref bytes) if bytes == "open"));
    assert!(probe.provider().await.unwrap().is_none());
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 3);
    let strict = GcsTokenProvider::metadata(metadata).unwrap();
    assert!(!strict.token().await.unwrap_err().is_transient());
    gcp.set(|state| state.metadata_status = 200);
    assert!(matches!(download().await.unwrap(), ObjectReply::Found(_)));
    advance(10).await;
    assert!(matches!(download().await.unwrap(), ObjectReply::Found(_)));
    assert_eq!(
        authorizations(&server),
        [
            Some("Bearer ya29.meta-1".into()),
            Some("Bearer ya29.meta-1".into()),
            None,
            None,
            Some("Bearer ya29.meta-2".into())
        ]
    );
    advance(61).await;
    gcp.set(|state| state.metadata_status = 503);
    assert!(probe.provider().await.unwrap_err().is_transient());
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 6);
}

#[tokio::test]
async fn a_refused_metadata_token_can_retry_a_public_read_unsigned() {
    let gcp = gcp().await;
    let probe = MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
    assert!(probe.provider().await.unwrap().is_some());
    gcp.set(|state| state.metadata_status = 404);
    let server = TestServer::start().await;
    server.put("/public/x", "open", None);
    server.state.lock().unwrap().custom = Some(Arc::new(|request| {
        request
            .headers
            .contains_key("authorization")
            .then(|| Reply::new(401, "refused"))
    }));
    let target = object(
        &server,
        "/public/x",
        Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe.clone())),
    );
    let (fetcher, _) = fetcher(config());
    let reply = fetcher.fetch_bytes(&target, 64).await.unwrap();
    assert!(matches!(reply, ObjectReply::Found(ref bytes) if bytes == "open"));
    assert_eq!(
        authorizations(&server),
        [Some("Bearer ya29.meta-1".into()), None]
    );
    assert!(probe.provider().await.unwrap().is_none());
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 2);
}

#[tokio::test]
async fn metadata_outages_after_discovery_remain_retryable() {
    let gcp = gcp().await;
    gcp.set(|state| state.expires_in = 60);
    let probe = MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
    assert!(probe.provider().await.unwrap().is_some());
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    gcp.set(|state| state.metadata_status = 503);
    assert!(probe.provider().await.unwrap_err().is_transient());
    gcp.set(|state| state.disconnect_metadata = true);
    assert!(probe.provider().await.unwrap_err().is_transient());
    gcp.set(|state| {
        state.disconnect_metadata = false;
        state.metadata_status = 200;
    });
    let provider = probe.provider().await.unwrap().unwrap();
    assert_eq!(provider.token().await.unwrap().expose(), "ya29.meta-2");
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 4);
}

#[tokio::test]
async fn repeated_metadata_failures_space_out_probes_for_public_downloads() {
    let gcp = gcp().await;
    gcp.set(|state| state.disconnect_metadata = true);
    let probe = MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
    for _ in 0..30 {
        assert!(probe.provider().await.unwrap().is_none());
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::time::resume();
    }
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 5);
}

#[tokio::test]
async fn a_disconnected_metadata_server_is_probed_again_after_backoff() {
    let gcp = gcp().await;
    gcp.set(|state| state.disconnect_metadata = true);
    let probe = MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
    assert!(probe.provider().await.unwrap().is_none());
    gcp.set(|state| state.disconnect_metadata = false);
    assert!(probe.provider().await.unwrap().is_none());
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 1);

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::time::resume();
    let results = futures::future::join_all((0..16).map(|_| probe.provider())).await;
    for result in results {
        let provider = result.unwrap().unwrap();
        assert_eq!(provider.token().await.unwrap().expose(), "ya29.meta-1");
    }
    assert_eq!(gcp.requests_to(METADATA_PATH).len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_metadata_server_requests_go_unsigned() {
    let server = TestServer::start().await;
    server.put("/public/x", "open", None);
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let probe = MetadataProbe::new(MetadataServer::new(&format!("http://{closed}")).unwrap());
    let target = object(
        &server,
        "/public/x",
        Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe)),
    );
    let (fetcher, _) = fetcher(config());
    let started = Instant::now();
    assert!(matches!(
        fetcher.fetch_bytes(&target, 64).await.unwrap(),
        ObjectReply::Found(ref bytes) if bytes == "open"
    ));
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(authorizations(&server), [None]);

    // something that answers without Metadata-Flavor is not a metadata server, and a VM
    // without a service account (404) has no token to give
    let gcp = gcp().await;
    let probe = || MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
    gcp.set(|state| state.metadata_flavor = false);
    assert!(probe().provider().await.unwrap().is_none());
    gcp.set(|state| {
        state.metadata_flavor = true;
        state.metadata_status = 404;
    });
    assert!(probe().provider().await.unwrap().is_none());

    // a metadata server answering with an error is an error, and the next use asks again
    gcp.set(|state| state.metadata_status = 503);
    let failing = probe();
    let err = failing.provider().await.unwrap_err();
    assert!(err.is_transient(), "{err}");
    gcp.set(|state| state.metadata_status = 200);
    assert!(failing.provider().await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_redirects_depend_on_the_credentials_sent() {
    let gcp = gcp().await;
    let origin = TestServer::start().await;
    let elsewhere = TestServer::start().await;
    elsewhere.put("/moved/x", "moved", None);
    let location = elsewhere.url("/moved/x?X-Goog-Signature=example");
    origin.state.lock().unwrap().custom = Some(Arc::new(move |_| {
        Some(Reply::new(307, "").header("Location", &location))
    }));
    let (fetcher, _) = fetcher(config());
    let target = || {
        let probe = MetadataProbe::new(MetadataServer::new(&gcp.base()).unwrap());
        object(
            &origin,
            "/b/x",
            Auth::Bearer(BearerAuth::MetadataOrUnsigned(probe)),
        )
    };
    let error = fetcher.fetch_bytes(&target(), 64).await.unwrap_err();
    assert!(format!("{error:#}").contains("refusing to pass a signature on"));
    assert!(elsewhere.requests().is_empty());

    gcp.set(|state| state.metadata_status = 404);
    let reply = fetcher.fetch_bytes(&target(), 64).await.unwrap();
    assert!(matches!(reply, ObjectReply::Found(ref bytes) if bytes == "moved"));
    assert_eq!(
        authorizations(&origin),
        [Some("Bearer ya29.meta-1".to_string()), None]
    );
    assert_eq!(authorizations(&elsewhere), [None]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bearer_token_never_follows_a_redirect_to_another_origin() {
    let gcp = gcp().await;
    let origin = TestServer::start().await;
    let elsewhere = TestServer::start().await;
    elsewhere.put("/moved/x", "moved", None);
    let location = elsewhere.url("/moved/x");
    origin.state.lock().unwrap().custom = Some(Arc::new(move |_| {
        Some(Reply::new(307, "").header("Location", &location))
    }));
    let (fetcher, _) = fetcher(config());
    let reply = fetcher
        .fetch_bytes(&object(&origin, "/b/x", bearer(service_account(&gcp))), 64)
        .await
        .unwrap();
    assert!(matches!(reply, ObjectReply::Found(ref bytes) if bytes == "moved"));
    assert_eq!(
        authorizations(&origin),
        [Some("Bearer ya29.sa-1".to_string())]
    );
    assert_eq!(authorizations(&elsewhere), [None]);
}
