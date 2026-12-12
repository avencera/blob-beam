//! Typed `404`/`403` replies from `Fetcher::fetch_bytes` and `Uploader::head`, the retried
//! `Uploader::delete_object`, and the public `retry` helper, against the mock S3

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use blob_beam::engine::{Fetcher, silent};
use blob_beam::retry::{GaveUp, RetryPolicy, retry};
use blob_beam::source::{Auth, RemoteObject};
use blob_beam::transport::{
    ObjectReply, StatusError, Transport, WriteBody, WriteMethod, WriteRequest,
};
use http::StatusCode;

use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::{config, transport_config};
use crate::upload::{PART, joined, target, uploader_on};
use crate::write::{REGION, credentials, signer};

fn reply(status: u16, code: &str) -> Fault {
    Fault::Reply {
        status,
        headers: Vec::new(),
        body: format!("<Error><Code>{code}</Code><Message>no</Message></Error>"),
    }
}

/// A `HEAD` reply carries no body
fn bare(status: u16) -> Fault {
    Fault::Reply {
        status,
        headers: Vec::new(),
        body: String::new(),
    }
}

fn status_of(report: &eyre::Report) -> Option<StatusCode> {
    report
        .downcast_ref::<StatusError>()
        .map(StatusError::status)
}

#[tokio::test]
async fn fetch_bytes_and_head_tell_404_from_403() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    mock.put_object("/bucket/here", b"payload");
    let fetcher = Fetcher::new(config(), silent()).unwrap();
    let object =
        |key: &str| RemoteObject::new(target(&mock, key).url().unwrap(), Auth::SigV4(signer()));

    let ObjectReply::Found(body) = fetcher.fetch_bytes(&object("here"), 1 << 20).await.unwrap()
    else {
        panic!("expected the object");
    };
    assert_eq!(&body[..], b"payload");

    let ObjectReply::Missing(error) = fetcher.fetch_bytes(&object("gone"), 1 << 20).await.unwrap()
    else {
        panic!("expected 404");
    };
    assert_eq!(error.status(), StatusCode::NOT_FOUND);
    assert!(error.to_string().contains("NoSuchKey"), "{error}");

    // a 403 is handed back at once, not retried, so the caller's own retry sees the object
    let gets = mock.requests_of(Op::GetObject).len();
    mock.fault_at(Op::GetObject, "/bucket/here", reply(403, "AccessDenied"), 1);
    let ObjectReply::Forbidden(error) =
        fetcher.fetch_bytes(&object("here"), 1 << 20).await.unwrap()
    else {
        panic!("expected 403");
    };
    assert_eq!(error.status(), StatusCode::FORBIDDEN);
    assert_eq!(mock.requests_of(Op::GetObject).len(), gets + 1);
    let again = fetcher.fetch_bytes(&object("here"), 1 << 20).await.unwrap();
    assert_eq!(&again.into_found().unwrap()[..], b"payload");

    // a 503 is still retried inside
    let gets = mock.requests_of(Op::GetObject).len();
    mock.fault_at(Op::GetObject, "/bucket/here", reply(503, "SlowDown"), 1);
    let body = fetcher
        .fetch_bytes(&object("here"), 1 << 20)
        .await
        .unwrap()
        .into_found()
        .unwrap();
    assert_eq!(&body[..], b"payload");
    assert_eq!(mock.requests_of(Op::GetObject).len(), gets + 2);

    // and a 400 is a fatal error carrying its status
    mock.fault_at(
        Op::GetObject,
        "/bucket/here",
        reply(400, "InvalidRequest"),
        1,
    );
    let error = fetcher
        .fetch_bytes(&object("here"), 1 << 20)
        .await
        .unwrap_err();
    assert_eq!(status_of(&error), Some(StatusCode::BAD_REQUEST));

    let (uploader, _events) =
        uploader_on(transport_config(), crate::upload::config(4 * PART, PART));
    let ObjectReply::Found(blob_beam::upload::ObjectInfo::S3(info)) = uploader
        .head(&blob_beam::upload::ObjectTarget::S3(target(&mock, "here")))
        .await
        .unwrap()
    else {
        panic!("expected the object");
    };
    assert_eq!(info.size, 7);
    let ObjectReply::Missing(error) = uploader
        .head(&blob_beam::upload::ObjectTarget::S3(target(&mock, "gone")))
        .await
        .unwrap()
    else {
        panic!("expected 404");
    };
    assert_eq!(error.status(), StatusCode::NOT_FOUND);

    // what a prefix-scoped grant gets for a missing key
    mock.fault_at(Op::HeadObject, "/bucket/gone", bare(403), 1);
    let ObjectReply::Forbidden(error) = uploader
        .head(&blob_beam::upload::ObjectTarget::S3(target(&mock, "gone")))
        .await
        .unwrap()
    else {
        panic!("expected 403");
    };
    assert_eq!(error.status(), StatusCode::FORBIDDEN);
    assert!(error.to_string().starts_with("HEAD: "), "{error}");
    mock.fault_at(Op::HeadObject, "/bucket/gone", bare(403), 1);
    let error = uploader
        .head(&blob_beam::upload::ObjectTarget::S3(target(&mock, "gone")))
        .await
        .unwrap()
        .into_option()
        .unwrap_err();
    assert_eq!(status_of(&error), Some(StatusCode::FORBIDDEN));

    mock.fault_at(Op::HeadObject, "/bucket/here", bare(400), 1);
    let error = uploader
        .head(&blob_beam::upload::ObjectTarget::S3(target(&mock, "here")))
        .await
        .unwrap_err();
    assert_eq!(status_of(&error), Some(StatusCode::BAD_REQUEST));
}

#[tokio::test]
async fn delete_object_retries_transient_failures_only() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let (uploader, events) = uploader_on(transport_config(), crate::upload::config(4 * PART, PART));

    mock.put_object("/bucket/doomed", b"x");
    mock.fault(Op::DeleteObject, None, reply(503, "SlowDown"), 1);
    uploader
        .delete_object(&target(&mock, "doomed"))
        .await
        .unwrap();
    assert!(mock.object("/bucket/doomed").is_none());
    assert_eq!(mock.requests_of(Op::DeleteObject).len(), 2);
    assert!(
        joined(&events).contains("DeleteObject"),
        "{}",
        joined(&events)
    );

    // a missing key is done, as is a store's 404 NoSuchKey for one
    uploader
        .delete_object(&target(&mock, "doomed"))
        .await
        .unwrap();
    mock.fault(Op::DeleteObject, None, reply(404, "NoSuchKey"), 1);
    uploader
        .delete_object(&target(&mock, "doomed"))
        .await
        .unwrap();

    // a 404 for anything else and a 403 fail at once
    let deletes = mock.requests_of(Op::DeleteObject).len();
    mock.fault(Op::DeleteObject, None, reply(404, "NoSuchBucket"), 1);
    let error = uploader
        .delete_object(&target(&mock, "doomed"))
        .await
        .unwrap_err();
    assert_eq!(status_of(&error), Some(StatusCode::NOT_FOUND));
    mock.put_object("/bucket/kept", b"x");
    mock.fault(Op::DeleteObject, None, reply(403, "AccessDenied"), 1);
    let error = uploader
        .delete_object(&target(&mock, "kept"))
        .await
        .unwrap_err();
    assert_eq!(status_of(&error), Some(StatusCode::FORBIDDEN));
    assert!(mock.object("/bucket/kept").is_some());
    assert_eq!(mock.requests_of(Op::DeleteObject).len(), deletes + 2);
}

#[tokio::test]
async fn the_public_retry_helper_drives_a_raw_write() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let transport = Transport::new(transport_config()).unwrap();
    let url = target(&mock, "raw").url().unwrap();
    let auth = Auth::SigV4(signer());
    let policy = RetryPolicy {
        max_retries: 2,
        base_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(20),
    };
    let notices = Arc::new(AtomicU32::new(0));
    let delete = || {
        let notices = notices.clone();
        retry(
            &policy,
            move |_| {
                notices.fetch_add(1, Ordering::Relaxed);
            },
            |_| async {
                let request =
                    WriteRequest::new(WriteMethod::Delete, &url, &auth, WriteBody::empty());
                let response = transport.send_write(request).await?;
                if response.status.is_success() {
                    Ok(response.status)
                } else {
                    Err(response.into_error("DeleteObject"))
                }
            },
        )
    };

    mock.put_object("/bucket/raw", b"x");
    mock.fault(Op::DeleteObject, None, reply(503, "SlowDown"), 1);
    assert_eq!(delete().await.unwrap(), StatusCode::NO_CONTENT);
    assert_eq!(notices.load(Ordering::Relaxed), 1);
    assert!(mock.object("/bucket/raw").is_none());

    // three 503s exhaust two retries
    mock.fault(Op::DeleteObject, None, reply(503, "SlowDown"), 3);
    let Err(GaveUp::Exhausted(report)) = delete().await else {
        panic!("expected the retries to run out");
    };
    assert!(
        report.to_string().contains("gave up after 3 attempts"),
        "{report}"
    );

    // a fatal status stops at once and keeps its status
    mock.fault(Op::DeleteObject, None, reply(403, "AccessDenied"), 1);
    let Err(GaveUp::Fatal(report)) = delete().await else {
        panic!("expected a fatal error");
    };
    assert_eq!(status_of(&report), Some(StatusCode::FORBIDDEN));
    let report: eyre::Report = GaveUp::Fatal(report).into();
    assert!(report.to_string().contains("403"), "{report}");
}
