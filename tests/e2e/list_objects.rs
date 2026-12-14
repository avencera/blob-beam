//! `Uploader::list_objects` against the mock S3: any key prefix, pagination, a limit, and the
//! errors that must end a listing (a looping token, `403`, `404`) or be retried (`503`)

use std::num::NonZeroUsize;

use blob_beam::s3proto::BucketObject;
use blob_beam::source::{Addressing, S3Auth, S3Endpoint};
use blob_beam::transport::StatusError;
use blob_beam::upload::{S3BucketTarget, Uploader};
use http::StatusCode;

use crate::mock_s3::{Fault, MockS3, Op};
use crate::support::transport_config;
use crate::upload::{Events, PART, joined, uploader_on};
use crate::write::{REGION, credentials, signer};

fn bucket(mock: &MockS3) -> S3BucketTarget {
    S3BucketTarget {
        endpoint: S3Endpoint::new(Some(&mock.base()), REGION, Addressing::PathStyle).unwrap(),
        bucket: "bucket".parse().unwrap(),
        auth: S3Auth::SigV4(signer()),
    }
}

fn uploader() -> (Uploader, Events) {
    uploader_on(transport_config(), crate::upload::config(4 * PART, PART))
}

fn keys(objects: &[BucketObject]) -> Vec<&str> {
    objects.iter().map(|object| object.key.as_str()).collect()
}

fn reply(status: u16, body: String) -> Fault {
    Fault::Reply {
        status,
        headers: Vec::new(),
        body,
    }
}

fn s3_error(status: u16, code: &str) -> Fault {
    reply(
        status,
        format!("<Error><Code>{code}</Code><Message>no</Message></Error>"),
    )
}

fn status_of(report: &eyre::Report) -> Option<StatusCode> {
    report
        .downcast_ref::<StatusError>()
        .map(StatusError::status)
}

/// The `ListObjectsV2` queries sent since request `mark`
fn list_queries(mock: &MockS3, mark: usize) -> Vec<String> {
    mock.requests()[mark..]
        .iter()
        .filter(|request| request.op == Some(Op::ListObjectsV2))
        .map(|request| {
            request
                .target
                .split_once('?')
                .map(|(_, query)| query.to_string())
                .unwrap_or_default()
        })
        .collect()
}

#[tokio::test]
async fn lists_any_prefix_across_pages_up_to_a_limit() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    let objects = [
        ("staging/run-1/a.bin", 10),
        ("staging/run-1/a.bin.part-0001", 3),
        ("staging/run-1/a.bin.part-0002", 4),
        ("staging/run-1/a.bin.part-0003", 5),
        ("staging/run-1/b.bin", 6),
        ("staging/run-1/sub/c.bin", 7),
        ("staging/run-10/x.bin", 8),
    ];
    for (key, len) in objects {
        mock.put_object(&format!("/bucket/{key}"), &vec![b'x'; len]);
    }
    let (uploader, _events) = uploader();
    let bucket = bucket(&mock);

    // a prefix that is not a directory lists the keys that continue it, with their sizes
    let parts = uploader
        .list_objects(&bucket, "staging/run-1/a.bin.part-", None)
        .await
        .unwrap();
    assert_eq!(
        keys(&parts),
        [
            "staging/run-1/a.bin.part-0001",
            "staging/run-1/a.bin.part-0002",
            "staging/run-1/a.bin.part-0003",
        ]
    );
    assert_eq!(
        parts.iter().map(|object| object.size).collect::<Vec<_>>(),
        [3, 4, 5]
    );
    assert!(parts.iter().all(|object| object.etag.is_some()));
    assert!(parts.iter().all(|object| object.last_modified.is_some()));

    // two keys a page: a directory prefix takes three signed pages, and run-10 stays out
    mock.state.lock().unwrap().list_objects_page = 2;
    let mark = mock.mark();
    let listed = uploader
        .list_objects(&bucket, "staging/run-1/", None)
        .await
        .unwrap();
    assert_eq!(
        keys(&listed),
        [
            "staging/run-1/a.bin",
            "staging/run-1/a.bin.part-0001",
            "staging/run-1/a.bin.part-0002",
            "staging/run-1/a.bin.part-0003",
            "staging/run-1/b.bin",
            "staging/run-1/sub/c.bin",
        ]
    );
    assert_eq!(
        list_queries(&mock, mark),
        [
            "list-type=2&prefix=staging%2Frun-1%2F",
            "continuation-token=tok-2&list-type=2&prefix=staging%2Frun-1%2F",
            "continuation-token=tok-4&list-type=2&prefix=staging%2Frun-1%2F",
        ]
    );

    // a limit stops once it is met, asking each page for no more than it still needs
    let mark = mock.mark();
    let limited = uploader
        .list_objects(&bucket, "staging/run-1/", NonZeroUsize::new(3))
        .await
        .unwrap();
    assert_eq!(keys(&limited), keys(&listed[..3]));
    assert_eq!(
        list_queries(&mock, mark),
        [
            "list-type=2&max-keys=3&prefix=staging%2Frun-1%2F",
            "continuation-token=tok-2&list-type=2&max-keys=1&prefix=staging%2Frun-1%2F",
        ]
    );

    // a page longer than the limit still returns only the limit
    mock.state.lock().unwrap().list_objects_page = 1000;
    let one = uploader
        .list_objects(&bucket, "", NonZeroUsize::new(1))
        .await
        .unwrap();
    assert_eq!(keys(&one), ["staging/run-1/a.bin"]);

    // the whole bucket, and a prefix nothing matches
    let all = uploader.list_objects(&bucket, "", None).await.unwrap();
    assert_eq!(all.len(), objects.len());
    let mark = mock.mark();
    let none = uploader
        .list_objects(&bucket, "staging/run-2/", None)
        .await
        .unwrap();
    assert!(none.is_empty());
    assert_eq!(list_queries(&mock, mark).len(), 1);
}

#[tokio::test]
async fn listing_errors_end_the_listing_and_transient_ones_retry() {
    let mock = MockS3::start(Some(credentials()), REGION).await;
    mock.put_object("/bucket/data/a.bin", b"abc");
    let (uploader, events) = uploader();
    let bucket = bucket(&mock);

    // a store that keeps handing back the same token would list forever
    let looping = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>data/a.bin</Key><Size>3</Size></Contents><NextContinuationToken>again</NextContinuationToken></ListBucketResult>";
    mock.fault(Op::ListObjectsV2, None, reply(200, looping.to_string()), 2);
    let mark = mock.mark();
    let error = uploader
        .list_objects(&bucket, "data/", None)
        .await
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("continuation token"),
        "{error:#}"
    );
    assert_eq!(list_queries(&mock, mark).len(), 2);

    // 403 and 404 fail at once, with the status in the report
    for (status, code, expected) in [
        (403, "AccessDenied", StatusCode::FORBIDDEN),
        (404, "NoSuchBucket", StatusCode::NOT_FOUND),
    ] {
        mock.fault(Op::ListObjectsV2, None, s3_error(status, code), 1);
        let mark = mock.mark();
        let error = uploader
            .list_objects(&bucket, "data/", None)
            .await
            .unwrap_err();
        assert_eq!(status_of(&error), Some(expected), "{error:#}");
        assert!(format!("{error:#}").contains(code), "{error:#}");
        assert_eq!(list_queries(&mock, mark).len(), 1, "{code} is not retried");
    }

    // a cut-off page is an error, never a short listing
    let cut = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>data/a.bin</Key><Size>3</Size></Contents>";
    mock.fault(Op::ListObjectsV2, None, reply(200, cut.to_string()), 1);
    assert!(uploader.list_objects(&bucket, "data/", None).await.is_err());

    // a 503 is retried, and the listing then completes
    mock.fault(Op::ListObjectsV2, None, s3_error(503, "SlowDown"), 1);
    let mark = mock.mark();
    let listed = uploader.list_objects(&bucket, "data/", None).await.unwrap();
    assert_eq!(keys(&listed), ["data/a.bin"]);
    assert_eq!(listed[0].size, 3);
    assert_eq!(list_queries(&mock, mark).len(), 2);
    assert!(
        joined(&events).contains("ListObjectsV2"),
        "{}",
        joined(&events)
    );
}
