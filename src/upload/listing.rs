//! Open multipart uploads in a bucket: `ListMultipartUploads` and `AbortMultipartUpload`, for
//! `blob-beam uploads list|abort` and for cleaning up after a lost `CreateMultipartUpload` reply

use std::fmt;

use eyre::{Result, bail, eyre};
use http::{HeaderMap, StatusCode};

use crate::retry::{AttemptError, GaveUp, retry};
use crate::s3proto::{S3Reply, S3Timestamp, UploadId, parse_list_multipart_uploads};
use crate::source::{BucketName, RemoteObject, S3Auth, S3Endpoint, S3Key};
use crate::transport::{WriteBody, WriteMethod, WriteRequest};
use crate::upload::target::{ObjectUrls, S3ObjectTarget};
use crate::upload::{UploadEvent, Uploader};

/// The largest `ListMultipartUploads` page body read (1,000 uploads of well under 2 KiB each)
const LIST_UPLOADS_LIMIT: usize = 8 << 20;

/// A bucket to list or abort uploads in
#[derive(Clone, Debug)]
pub struct S3BucketTarget {
    /// The endpoint and region
    pub endpoint: S3Endpoint,
    /// The bucket
    pub bucket: BucketName,
    /// How requests authenticate
    pub auth: S3Auth,
}

impl S3BucketTarget {
    /// The object `key` in this bucket (the provider only matters for uploads, so it is
    /// detected from the endpoint)
    pub fn object(&self, key: S3Key) -> S3ObjectTarget {
        S3ObjectTarget::new(
            self.endpoint.clone(),
            self.bucket.clone(),
            key,
            self.auth.clone(),
        )
    }
}

/// One open multipart upload
#[derive(Clone)]
pub struct MultipartUploadInfo {
    /// The key it will create, as listed
    pub key: String,
    upload_id: UploadId,
    /// When it was created, on the store's clock
    pub initiated: S3Timestamp,
}

impl MultipartUploadInfo {
    /// The upload ID, a capability: it can add parts to, complete or abort the upload
    pub fn upload_id(&self) -> &UploadId {
        &self.upload_id
    }
}

impl fmt::Debug for MultipartUploadInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultipartUploadInfo")
            .field("key", &self.key)
            .field("initiated", &self.initiated)
            .finish_non_exhaustive()
    }
}

/// What `AbortMultipartUpload` found
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortOutcome {
    /// The upload and its parts were removed
    Aborted,
    /// No such upload: it was completed or aborted already
    Gone,
}

impl Uploader {
    /// Every open multipart upload whose key starts with `prefix` (`ListMultipartUploads`,
    /// following `NextKeyMarker`/`NextUploadIdMarker`), sorted by key and then initiation;
    /// stops with an error after `max_pages` pages of 1,000 rather than listing forever
    pub async fn list_uploads(
        &self,
        bucket: &S3BucketTarget,
        prefix: &str,
        max_pages: usize,
    ) -> Result<Vec<MultipartUploadInfo>> {
        let auth = match &bucket.auth {
            S3Auth::Unsigned => crate::source::Auth::None,
            S3Auth::SigV4(signer) => crate::source::Auth::SigV4(signer.clone()),
        };
        let mut uploads = Vec::new();
        let mut marker: Option<(String, UploadId)> = None;
        let headers = HeaderMap::new();
        for _ in 0..max_pages {
            let url = bucket.endpoint.uploads_url(
                &bucket.bucket,
                prefix,
                marker.as_ref().map(|(key, id)| (key.as_str(), id.as_str())),
            )?;
            let object = RemoteObject::new(url, auth.clone());
            let body = retry(
                &self.inner.config.retry,
                |notice| {
                    self.emit(UploadEvent::Retrying {
                        target: object.url.clone(),
                        attempt: notice.attempt,
                        delay: notice.delay,
                        reason: format!("ListMultipartUploads: {}", notice.reason),
                    });
                },
                |_| async {
                    let reply = self
                        .inner
                        .transport
                        .get_s3(&object, &headers, LIST_UPLOADS_LIMIT)
                        .await;
                    // a store may quote the page marker's upload ID in its error text
                    match &marker {
                        Some((_, id)) => reply.map_err(|error| without_upload_id(error, id)),
                        None => reply,
                    }
                },
            )
            .await
            .map_err(GaveUp::into_report)?;
            let body = match body {
                S3Reply::Success(body) => body,
                S3Reply::Error(error) => bail!("ListMultipartUploads failed: {error}"),
            };
            let page = match parse_list_multipart_uploads(&body)? {
                S3Reply::Success(page) => page,
                S3Reply::Error(error) => bail!("ListMultipartUploads failed: {error}"),
            };
            uploads.extend(page.uploads.into_iter().map(|upload| MultipartUploadInfo {
                key: upload.key,
                upload_id: upload.upload_id,
                initiated: upload.initiated,
            }));
            let Some(next) = page.next else {
                return Ok(uploads);
            };
            let next = (next.key, next.upload_id);
            if marker.as_ref() == Some(&next) {
                bail!("ListMultipartUploads repeated its page marker");
            }
            marker = Some(next);
        }
        bail!("ListMultipartUploads listed more than {max_pages} pages")
    }

    /// Aborts one multipart upload of `target` (`AbortMultipartUpload`), retrying transient
    /// failures
    pub async fn abort_upload(
        &self,
        target: &S3ObjectTarget,
        upload_id: &UploadId,
    ) -> Result<AbortOutcome> {
        let urls = ObjectUrls::new(target)?;
        self.abort_at(&urls, upload_id, |notice| {
            self.emit(UploadEvent::Retrying {
                target: urls.object.clone(),
                attempt: notice.attempt,
                delay: notice.delay,
                reason: format!("AbortMultipartUpload: {}", notice.reason),
            });
        })
        .await
    }

    /// `AbortMultipartUpload` of `upload_id` at `urls`, calling `notify` before each retry
    pub(crate) async fn abort_at(
        &self,
        urls: &ObjectUrls,
        upload_id: &UploadId,
        notify: impl FnMut(crate::retry::RetryNotice),
    ) -> Result<AbortOutcome> {
        let url = urls.upload(upload_id)?;
        retry(&self.inner.config.retry, notify, |_| {
            let url = &url;
            async move {
                let request =
                    WriteRequest::new(WriteMethod::Delete, url, &urls.auth, WriteBody::empty());
                let response = self.inner.transport.send_write(request).await?;
                match response.status {
                    StatusCode::NO_CONTENT | StatusCode::OK => Ok(AbortOutcome::Aborted),
                    StatusCode::NOT_FOUND
                        if response
                            .s3_error()
                            .is_some_and(|error| error.code.as_str() == "NoSuchUpload") =>
                    {
                        Ok(AbortOutcome::Gone)
                    }
                    _ => Err::<_, AttemptError>(response.into_error("AbortMultipartUpload")),
                }
            }
        })
        .await
        .map_err(GaveUp::into_report)
    }
}

/// `error` with any copy of the upload ID cut out of the server's text, which the read path
/// keeps for downloads but which may quote the ID here
pub(crate) fn without_upload_id(error: AttemptError, upload: &UploadId) -> AttemptError {
    let scrub = |text: &str| text.replace(upload.as_str(), "<upload-id>");
    match error {
        AttemptError::Transient {
            reason,
            retry_after,
        } => AttemptError::Transient {
            reason: scrub(&reason),
            retry_after,
        },
        AttemptError::Fatal(report) => AttemptError::Fatal(eyre!(scrub(&format!("{report:#}")))),
    }
}
