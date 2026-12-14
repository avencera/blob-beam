//! The transport's write path against the mock S3: signed `PutObject` and multipart requests,
//! the typed XML parsers, CRC-64/NVME end to end, and write faults

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use blob_beam::checksum::{CRC64NVME_HEADER, Crc64Nvme};
use blob_beam::engine::{Fetcher, silent};
use blob_beam::retry::AttemptError;
use blob_beam::s3proto::{
    ChecksumType, CompletePart, ETag, PartNumber, S3Reply, UploadId,
    complete_multipart_upload_body, parse_complete_multipart_upload,
    parse_initiate_multipart_upload, parse_list_parts,
};
use blob_beam::sigv4::{AmzDate, AwsCredentials, PayloadHash, S3Signer, Secret};
use blob_beam::source::{Addressing, Auth, RemoteObject, S3Endpoint};
use blob_beam::transport::{
    Transport, TransportConfig, WriteBody, WriteMethod, WriteRequest, WriteResponse,
};
use blob_beam::types::{Blake3Hex, RedactedUrl, Sha256Hex};
use bytes::Bytes;
use http::header::IF_NONE_MATCH;
use http::{HeaderMap, HeaderValue, StatusCode};

use crate::crc64::crc64nvme;
use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::{config, data, transport_config};

pub const REGION: &str = "us-east-1";

pub fn credentials() -> AwsCredentials {
    AwsCredentials {
        access_key_id: "AKIDUPLOAD".into(),
        secret_access_key: Secret::new("UPLOADSECRET"),
        session_token: Some(Secret::new("UPLOADTOKEN")),
    }
}

pub fn signer() -> Arc<S3Signer> {
    Arc::new(S3Signer::new(credentials(), REGION))
}

fn object_url(mock: &MockS3, key: &str) -> RedactedUrl {
    S3Endpoint::new(Some(&mock.base()), REGION, Addressing::PathStyle)
        .unwrap()
        .object_url(&"bucket".parse().unwrap(), &key.parse().unwrap())
        .unwrap()
}

fn with_query(url: &RedactedUrl, query: &str) -> RedactedUrl {
    RedactedUrl::parse(&format!("{}?{query}", url.expose())).unwrap()
}

fn part_query(upload: &UploadId, number: PartNumber) -> String {
    format!("partNumber={number}&uploadId={}", upload.as_str())
}

async fn send(
    transport: &Transport,
    method: WriteMethod,
    url: &RedactedUrl,
    auth: &Auth,
    body: WriteBody,
    headers: &[(&'static str, String)],
) -> Result<WriteResponse, AttemptError> {
    let mut request = WriteRequest::new(method, url, auth, body);
    for (name, value) in headers {
        request
            .headers
            .insert(*name, HeaderValue::from_str(value).unwrap());
    }
    transport.send_write(request).await
}

fn transient_reason(result: Result<WriteResponse, AttemptError>) -> String {
    match result {
        Err(AttemptError::Transient { reason, .. }) => reason,
        Err(AttemptError::Fatal(report)) => panic!("expected a transient error, got {report:#}"),
        Ok(response) => panic!("expected a transient error, got {}", response.status),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_object_signs_metadata_checksum_and_precondition_on_the_wire() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let transport = Transport::new(transport_config()).unwrap();
    let auth = Auth::SigV4(signer());
    let url = object_url(&mock, "dir/a b.bin");
    let body = Bytes::from(data(300_000, 1));
    let crc = Crc64Nvme::of(&body);
    assert_eq!(crc.value(), crc64nvme(&body));

    let sent = Arc::new(AtomicU64::new(0));
    let counter = sent.clone();
    let mut request = WriteRequest::new(
        WriteMethod::Put,
        &url,
        &auth,
        WriteBody::unsigned(body.clone()),
    );
    request.headers.insert(
        "x-amz-meta-blake3",
        HeaderValue::from_str(&Blake3Hex::digest(&body).to_string()).unwrap(),
    );
    request
        .headers
        .insert("x-amz-meta-note", HeaderValue::from_static("spaced   out"));
    request.headers.insert(
        CRC64NVME_HEADER,
        HeaderValue::from_str(&crc.to_base64()).unwrap(),
    );
    request
        .headers
        .insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
    request.progress = Some(Arc::new(move |bytes| {
        counter.fetch_add(bytes, Ordering::Relaxed);
    }));
    let response = transport.send_write(request).await.unwrap();
    assert_eq!(response.status, StatusCode::OK, "{:?}", response.s3_error());
    assert_eq!(sent.load(Ordering::Relaxed), body.len() as u64);

    let stored = mock.object("/bucket/dir/a%20b.bin").unwrap();
    assert_eq!(stored.data, body);
    assert_eq!(stored.crc64nvme, Some(crc.value()));
    assert_eq!(stored.metadata["x-amz-meta-note"], "spaced   out");
    assert_eq!(response.header("etag"), Some(stored.etag.as_str()));
    assert_eq!(
        response
            .header(CRC64NVME_HEADER)
            .map(str::parse::<Crc64Nvme>)
            .transpose()
            .unwrap(),
        Some(crc)
    );
    let put = mock.requests().pop().unwrap();
    assert_eq!(put.headers["content-length"], body.len().to_string());
    assert_eq!(put.headers["x-amz-content-sha256"], "UNSIGNED-PAYLOAD");
    assert!(
        put.headers["authorization"].contains(
            "SignedHeaders=host;if-none-match;x-amz-checksum-crc64nvme;x-amz-content-sha256;\
             x-amz-date;x-amz-meta-blake3;x-amz-meta-note;x-amz-security-token,"
        ),
        "{}",
        put.headers["authorization"]
    );

    // the precondition now fails, as a typed error the caller can tell apart
    let again = send(
        &transport,
        WriteMethod::Put,
        &url,
        &auth,
        WriteBody::unsigned(body.clone()),
        &[("if-none-match", "*".into())],
    )
    .await
    .unwrap();
    assert_eq!(again.status, StatusCode::PRECONDITION_FAILED);
    let error = again.s3_error().unwrap();
    assert_eq!(error.code.as_str(), "PreconditionFailed");
    assert_eq!(error.request_id.as_deref(), Some("MOCKREQ1"));
    assert!(matches!(again.into_error("PUT"), AttemptError::Fatal(_)));

    // a signed payload: the mock recomputes the body's SHA-256
    let small = Bytes::from_static(b"signed payload body");
    let signed_url = object_url(&mock, "signed.txt");
    let response = send(
        &transport,
        WriteMethod::Put,
        &signed_url,
        &auth,
        WriteBody::sha256(small.clone()),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(
        mock.requests().pop().unwrap().headers["x-amz-content-sha256"],
        Sha256Hex::digest(&small).to_string()
    );

    // a raw signed HEAD with checksum mode reads the full-object CRC back
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-checksum-mode", HeaderValue::from_static("ENABLED"));
    signer()
        .sign_request(
            "HEAD",
            url.expose(),
            &mut headers,
            PayloadHash::Unsigned,
            &AmzDate::now(),
        )
        .unwrap();
    let head = reqwest::Client::new()
        .head(url.expose().clone())
        .headers(headers)
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    let header = |name: &str| head.headers()[name].to_str().unwrap().to_string();
    assert_eq!(header(CRC64NVME_HEADER).parse::<Crc64Nvme>().unwrap(), crc);
    assert_eq!(header("x-amz-checksum-type"), "FULL_OBJECT");
    assert_eq!(header("content-length"), body.len().to_string());

    // wrong keys are refused by the wire check
    let wrong = Auth::SigV4(Arc::new(S3Signer::new(
        AwsCredentials {
            secret_access_key: Secret::new("WRONG"),
            ..credentials()
        },
        REGION,
    )));
    let denied = send(
        &transport,
        WriteMethod::Put,
        &object_url(&mock, "denied"),
        &wrong,
        WriteBody::unsigned(Bytes::from_static(b"x")),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert_eq!(
        denied.s3_error().unwrap().code.as_str(),
        "SignatureDoesNotMatch"
    );
    assert!(mock.object("/bucket/denied").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipart_upload_round_trips_with_a_full_object_crc() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    mock.state.lock().unwrap().min_part_size = 64 * 1024;
    let transport = Transport::new(transport_config()).unwrap();
    let auth = Auth::SigV4(signer());
    let base = object_url(&mock, "big/object.bin");

    let created = send(
        &transport,
        WriteMethod::Post,
        &with_query(&base, "uploads"),
        &auth,
        WriteBody::empty(),
        &[
            ("x-amz-checksum-algorithm", "CRC64NVME".into()),
            ("x-amz-checksum-type", "FULL_OBJECT".into()),
            ("x-amz-meta-source", "p0-test".into()),
        ],
    )
    .await
    .unwrap();
    assert_eq!(created.status, StatusCode::OK);
    let S3Reply::Success(upload) = parse_initiate_multipart_upload(&created.body).unwrap() else {
        panic!("expected an upload ID");
    };

    // four parts, the last one shorter
    let whole = Bytes::from(data(3 * 100_000 + 37_123, 2));
    let mut parts = Vec::new();
    let mut combined: Option<Crc64Nvme> = None;
    let mut number = PartNumber::FIRST;
    for chunk in whole.chunks(100_000) {
        let chunk = whole.slice_ref(chunk);
        let crc = Crc64Nvme::of(&chunk);
        let response = send(
            &transport,
            WriteMethod::Put,
            &with_query(&base, &part_query(&upload, number)),
            &auth,
            WriteBody::unsigned(chunk.clone()),
            &[(CRC64NVME_HEADER, crc.to_base64())],
        )
        .await
        .unwrap();
        assert_eq!(response.status, StatusCode::OK, "{:?}", response.s3_error());
        let etag: ETag = response.header("etag").unwrap().parse().unwrap();
        parts.push(CompletePart {
            number,
            etag,
            crc64nvme: Some(crc),
        });
        combined = Some(match combined {
            None => crc,
            Some(acc) => acc.combine(crc, chunk.len() as u64),
        });
        number = number.next().unwrap();
    }
    let combined = combined.unwrap();
    assert_eq!(
        combined.value(),
        crc64nvme(&whole),
        "combine == the whole buffer"
    );

    // ListParts through a fetcher sharing the transport, two parts a page
    let fetcher = Fetcher::with_transport(transport.clone(), config(), silent());
    let mut listed = Vec::new();
    let mut marker: Option<PartNumber> = None;
    let mut pages = 0;
    loop {
        let marker_query = marker.map_or(String::new(), |m| format!("&part-number-marker={m}"));
        let url = with_query(
            &base,
            &format!("max-parts=2{marker_query}&uploadId={}", upload.as_str()),
        );
        let body = fetcher
            .fetch_bytes(&RemoteObject::new(url, auth.clone()), 1 << 20)
            .await
            .unwrap()
            .into_found()
            .unwrap();
        let S3Reply::Success(page) = parse_list_parts(&body).unwrap() else {
            panic!("expected a page");
        };
        pages += 1;
        assert_eq!(page.upload_id, upload);
        listed.extend(page.parts);
        match page.next_marker {
            Some(next) => {
                assert!(marker.is_none_or(|m| next > m), "the marker moves forward");
                marker = Some(next);
            }
            None => break,
        }
    }
    assert_eq!(pages, 2);
    assert_eq!(listed.len(), 4);
    for (listed, sent) in listed.iter().zip(&parts) {
        assert_eq!(listed.number, sent.number);
        assert_eq!(listed.etag, sent.etag);
        assert_eq!(listed.crc64nvme, sent.crc64nvme);
    }
    assert_eq!(listed[3].size, 37_123);

    let body = complete_multipart_upload_body(&parts).unwrap();
    let done = send(
        &transport,
        WriteMethod::Post,
        &with_query(&base, &format!("uploadId={}", upload.as_str())),
        &auth,
        WriteBody::sha256(Bytes::from(body)),
        &[
            (CRC64NVME_HEADER, combined.to_base64()),
            ("x-amz-checksum-type", "FULL_OBJECT".into()),
        ],
    )
    .await
    .unwrap();
    assert_eq!(done.status, StatusCode::OK, "{:?}", done.s3_error());
    let S3Reply::Success(completed) = parse_complete_multipart_upload(&done.body).unwrap() else {
        panic!("expected a completed upload");
    };
    assert_eq!(completed.crc64nvme, Some(combined));
    assert_eq!(completed.checksum_type, Some(ChecksumType::FullObject));
    let stored = mock.object("/bucket/big/object.bin").unwrap();
    assert_eq!(stored.data, whole);
    assert_eq!(completed.etag.as_str(), stored.etag);
    assert_eq!(stored.metadata["x-amz-meta-source"], "p0-test");

    // abort: once fine, then NoSuchUpload as a typed error
    let created = send(
        &transport,
        WriteMethod::Post,
        &with_query(&base, "uploads"),
        &auth,
        WriteBody::empty(),
        &[],
    )
    .await
    .unwrap();
    let S3Reply::Success(other) = parse_initiate_multipart_upload(&created.body).unwrap() else {
        panic!("expected an upload ID");
    };
    // an upload ID only works on the key it was created for
    let elsewhere = with_query(
        &object_url(&mock, "another/key.bin"),
        &format!("uploadId={}", other.as_str()),
    );
    let misplaced = send(
        &transport,
        WriteMethod::Post,
        &elsewhere,
        &auth,
        WriteBody::sha256(Bytes::from(complete_multipart_upload_body(&parts).unwrap())),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(misplaced.status, StatusCode::NOT_FOUND);
    assert_eq!(misplaced.s3_error().unwrap().code.as_str(), "NoSuchUpload");
    assert!(mock.object("/bucket/another/key.bin").is_none());

    let abort_url = with_query(&base, &format!("uploadId={}", other.as_str()));
    let aborted = send(
        &transport,
        WriteMethod::Delete,
        &abort_url,
        &auth,
        WriteBody::empty(),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(aborted.status, StatusCode::NO_CONTENT);
    let again = send(
        &transport,
        WriteMethod::Delete,
        &abort_url,
        &auth,
        WriteBody::empty(),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(again.status, StatusCode::NOT_FOUND);
    assert_eq!(again.s3_error().unwrap().code.as_str(), "NoSuchUpload");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_answering_200_then_an_error_is_a_transient_s3_error() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let transport = Transport::new(transport_config()).unwrap();
    let auth = Auth::SigV4(signer());
    let base = object_url(&mock, "slow.bin");
    let created = send(
        &transport,
        WriteMethod::Post,
        &with_query(&base, "uploads"),
        &auth,
        WriteBody::empty(),
        &[],
    )
    .await
    .unwrap();
    let S3Reply::Success(upload) = parse_initiate_multipart_upload(&created.body).unwrap() else {
        panic!("expected an upload ID");
    };
    let part = Bytes::from(data(10_000, 3));
    let uploaded = send(
        &transport,
        WriteMethod::Put,
        &with_query(&base, &part_query(&upload, PartNumber::FIRST)),
        &auth,
        WriteBody::unsigned(part.clone()),
        &[],
    )
    .await
    .unwrap();
    let parts = [CompletePart {
        number: PartNumber::FIRST,
        etag: uploaded.header("etag").unwrap().parse().unwrap(),
        crc64nvme: None,
    }];
    let complete_url = with_query(&base, &format!("uploadId={}", upload.as_str()));
    let complete_body = complete_multipart_upload_body(&parts).unwrap();

    mock.fault(
        Op::CompleteMultipartUpload,
        None,
        Fault::Reply {
            status: 200,
            headers: vec![("Content-Type".into(), "application/xml".into())],
            body: format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n{}<Error><Code>InternalError</Code><Message>We encountered an internal error.</Message><RequestId>REQ42</RequestId></Error>",
                " \n".repeat(64)
            ),
        },
        1,
    );
    let response = send(
        &transport,
        WriteMethod::Post,
        &complete_url,
        &auth,
        WriteBody::sha256(Bytes::from(complete_body.clone())),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let S3Reply::Error(error) = parse_complete_multipart_upload(&response.body).unwrap() else {
        panic!("a 200 with an <Error> body must not pass for a completed upload");
    };
    assert_eq!(error.code.as_str(), "InternalError");
    assert_eq!(error.request_id.as_deref(), Some("REQ42"));
    assert!(error.is_transient());

    // the upload is still open, so the retry completes it
    let response = send(
        &transport,
        WriteMethod::Post,
        &complete_url,
        &auth,
        WriteBody::sha256(Bytes::from(complete_body)),
        &[],
    )
    .await
    .unwrap();
    let S3Reply::Success(completed) = parse_complete_multipart_upload(&response.body).unwrap()
    else {
        panic!("expected a completed upload");
    };
    assert_eq!(completed.crc64nvme, None);
    assert_eq!(mock.object("/bucket/slow.bin").unwrap().data, part);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_faults_are_transient_and_redirects_are_fatal() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let transport = Transport::new(TransportConfig {
        stall_timeout: Duration::from_millis(400),
        ..transport_config()
    })
    .unwrap();
    let auth = Auth::SigV4(signer());
    let upload: UploadId = "secret-upload-id".parse().unwrap();
    let url = with_query(
        &object_url(&mock, "faulty.bin"),
        &part_query(&upload, PartNumber::FIRST),
    );
    let put_url = object_url(&mock, "faulty.bin");

    // the connection drops mid-body
    mock.fault(Op::UploadPart, None, Fault::DropMidBody(100_000), 1);
    let reason = transient_reason(
        send(
            &transport,
            WriteMethod::Put,
            &url,
            &auth,
            WriteBody::unsigned(Bytes::from(data(1 << 20, 4))),
            &[],
        )
        .await,
    );
    assert!(
        reason.contains("PUT") && reason.contains("faulty.bin"),
        "{reason}"
    );
    assert!(!reason.contains("secret-upload-id"), "{reason}");
    let dropped = mock
        .requests()
        .into_iter()
        .find(|request| request.op == Some(Op::UploadPart))
        .unwrap();
    assert_eq!(dropped.method, "PUT");
    assert!(
        dropped.target.contains("partNumber=1"),
        "{}",
        dropped.target
    );
    assert_eq!(dropped.body_len, 100_000);
    assert_eq!(dropped.headers["content-length"], (1 << 20).to_string());

    // the server stops reading the body: no progress for the stall timeout
    mock.fault(
        Op::PutObject,
        None,
        Fault::StallBody {
            after: 1 << 20,
            pause: Duration::from_secs(5),
        },
        1,
    );
    let started = Instant::now();
    let reason = transient_reason(
        send(
            &transport,
            WriteMethod::Put,
            &put_url,
            &auth,
            WriteBody::unsigned(Bytes::from(vec![7u8; 16 << 20])),
            &[],
        )
        .await,
    );
    assert!(reason.contains("request body stalled"), "{reason}");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );

    // the whole body arrives but no headers come back
    mock.fault(
        Op::PutObject,
        None,
        Fault::DelayResponse(Duration::from_secs(3)),
        1,
    );
    let started = Instant::now();
    let reason = transient_reason(
        send(
            &transport,
            WriteMethod::Put,
            &put_url,
            &auth,
            WriteBody::unsigned(Bytes::from_static(b"small")),
            &[],
        )
        .await,
    );
    assert!(reason.contains("no response headers"), "{reason}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );

    // throttling comes back as a response the caller classifies as transient
    mock.fault(
        Op::PutObject,
        None,
        Fault::Reply {
            status: 503,
            headers: vec![("Retry-After".into(), "2".into())],
            body: "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>".into(),
        },
        1,
    );
    let throttled = send(
        &transport,
        WriteMethod::Put,
        &put_url,
        &auth,
        WriteBody::unsigned(Bytes::from_static(b"small")),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(throttled.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(throttled.s3_error().unwrap().is_transient());
    match throttled.into_error("PUT") {
        AttemptError::Transient {
            reason,
            retry_after,
        } => {
            assert_eq!(retry_after, Some(Duration::from_secs(2)));
            assert!(reason.contains("SlowDown"), "{reason}");
        }
        AttemptError::Fatal(report) => panic!("expected transient, got {report:#}"),
    }

    // a redirect is never followed, whatever it points at
    let elsewhere = MockS3::start(None, REGION).await;
    mock.fault(
        Op::UploadPart,
        None,
        Fault::Reply {
            status: 307,
            headers: vec![(
                "Location".into(),
                format!("{}/bucket/faulty.bin?uploadId=x", elsewhere.base()),
            )],
            body: String::new(),
        },
        1,
    );
    match send(
        &transport,
        WriteMethod::Put,
        &url,
        &auth,
        WriteBody::unsigned(Bytes::from_static(b"part")),
        &[],
    )
    .await
    {
        Err(AttemptError::Fatal(report)) => {
            let message = format!("{report:#}");
            assert!(message.contains("never follow redirects"), "{message}");
            assert!(message.contains("faulty.bin?<redacted>"), "{message}");
        }
        other => panic!("expected a fatal redirect error, got {other:?}"),
    }
    assert!(elsewhere.requests().is_empty());

    // a success that arrives before the body was sent is never passed on as one
    mock.fault(
        Op::UploadPart,
        None,
        Fault::EarlyReply {
            after: 64 * 1024,
            status: 200,
            pause: Duration::from_secs(2),
        },
        1,
    );
    match send(
        &transport,
        WriteMethod::Put,
        &url,
        &auth,
        WriteBody::unsigned(Bytes::from(vec![1u8; 16 << 20])),
        &[],
    )
    .await
    {
        Err(AttemptError::Fatal(report)) => {
            let message = format!("{report:#}");
            assert!(message.contains("body bytes were sent"), "{message}");
        }
        other => panic!("expected a fatal early success, got {other:?}"),
    }

    // an error status survives a body that stalls
    mock.fault(
        Op::PutObject,
        None,
        Fault::StallReplyBody {
            status: 412,
            pause: Duration::from_secs(3),
        },
        1,
    );
    let conflict = send(
        &transport,
        WriteMethod::Put,
        &put_url,
        &auth,
        WriteBody::unsigned(Bytes::from_static(b"small")),
        &[("if-none-match", "*".into())],
    )
    .await
    .unwrap();
    assert_eq!(conflict.status, StatusCode::PRECONDITION_FAILED);
    assert!(conflict.body.is_empty());

    // error text never quotes the query the URL display hides
    mock.fault(
        Op::UploadPart,
        None,
        Fault::Reply {
            status: 403,
            headers: Vec::new(),
            body: "<Error><Code>AccessDenied</Code><Message>no access to upload secret-upload-id</Message><RequestId>R9</RequestId></Error>".into(),
        },
        1,
    );
    let denied = send(
        &transport,
        WriteMethod::Put,
        &url,
        &auth,
        WriteBody::unsigned(Bytes::from_static(b"part")),
        &[],
    )
    .await
    .unwrap();
    match denied.into_error("UploadPart") {
        AttemptError::Fatal(report) => {
            let message = format!("{report:#}");
            assert!(
                message.contains("AccessDenied (request ID R9)"),
                "{message}"
            );
            assert!(!message.contains("secret-upload-id"), "{message}");
        }
        AttemptError::Transient { reason, .. } => panic!("expected fatal, got {reason}"),
    }

    // Host comes from the URL; a conflicting header would break the signature
    match send(
        &transport,
        WriteMethod::Put,
        &put_url,
        &auth,
        WriteBody::unsigned(Bytes::from_static(b"x")),
        &[("host", "other.example".into())],
    )
    .await
    {
        Err(AttemptError::Fatal(report)) => {
            assert!(format!("{report:#}").contains("Host"), "{report:#}");
        }
        other => panic!("expected a fatal Host error, got {other:?}"),
    }

    // after all that the same transport still writes normally
    let ok = send(
        &transport,
        WriteMethod::Put,
        &put_url,
        &auth,
        WriteBody::unsigned(Bytes::from_static(b"fine")),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(ok.status, StatusCode::OK);
    assert_eq!(
        &mock.object("/bucket/faulty.bin").unwrap().data[..],
        b"fine"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_hold_a_slot_of_the_shared_request_budget() {
    let mock = MockS3::start(None, REGION).await;
    let transport = Transport::new(TransportConfig {
        connections: NonZeroUsize::new(1).unwrap(),
        ..transport_config()
    })
    .unwrap();
    mock.fault(
        Op::PutObject,
        None,
        Fault::DelayResponse(Duration::from_millis(200)),
        3,
    );
    let auth = Auth::None;
    let writes = (0..3).map(|index| {
        let transport = transport.clone();
        let url = object_url(&mock, &format!("budget-{index}"));
        let auth = auth.clone();
        tokio::spawn(async move {
            send(
                &transport,
                WriteMethod::Put,
                &url,
                &auth,
                WriteBody::unsigned(Bytes::from(vec![index as u8; 1000])),
                &[],
            )
            .await
            .unwrap()
            .status
        })
    });
    for write in writes.collect::<Vec<_>>() {
        assert_eq!(write.await.unwrap(), StatusCode::OK);
    }
    assert_eq!(mock.state.lock().unwrap().max_inflight, 1);
    assert_eq!(mock.object("/bucket/budget-2").unwrap().data.len(), 1000);
}
