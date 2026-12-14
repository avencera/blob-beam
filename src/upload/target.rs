//! Where an upload goes, the request URLs for each S3 verb, and what `HeadObject` says about
//! an object

use std::collections::BTreeMap;
use std::fmt;

use eyre::{Result, WrapErr, eyre};
use http::HeaderMap;
use http::header::{CONTENT_LENGTH, ETAG};
use serde::Serialize;

use crate::checksum::{CRC64NVME_HEADER, Crc64Nvme};
use crate::s3proto::{ChecksumType, ETag, PartNumber, UploadId, VersionId};
use crate::sigv4::encode_query_component;
use crate::source::{Auth, BucketName, RemoteObject, S3Auth, S3Endpoint, S3Key};
use crate::types::{RedactedUrl, parse_decimal};
use crate::upload::limits::S3Provider;
use crate::upload::metadata::{META_PREFIX, WRITE_MARKER_NAME, WriteMarker};

/// An object target with provider-specific credentials
#[derive(Clone, Debug)]
pub enum ObjectTarget {
    /// An S3-compatible object
    S3(S3ObjectTarget),
    /// A Cloud Storage object
    Gcs(crate::gcs::GcsObjectTarget),
}

/// One S3 object to write or inspect: endpoint, bucket, key, credentials and the provider
/// profile that decides which features the upload may use
#[derive(Clone, Debug)]
pub struct S3ObjectTarget {
    /// The endpoint and region
    pub endpoint: S3Endpoint,
    /// The bucket
    pub bucket: BucketName,
    /// The key
    pub key: S3Key,
    /// How requests authenticate
    pub auth: S3Auth,
    /// The store behind the endpoint; [`S3ObjectTarget::new`] detects it from the host
    pub provider: S3Provider,
}

impl S3ObjectTarget {
    /// A target whose provider is detected from the endpoint (see [`S3Provider::detect`])
    pub fn new(endpoint: S3Endpoint, bucket: BucketName, key: S3Key, auth: S3Auth) -> Self {
        Self {
            provider: S3Provider::detect(&endpoint),
            endpoint,
            bucket,
            key,
            auth,
        }
    }

    /// The object URL, with no query
    pub fn url(&self) -> Result<RedactedUrl> {
        self.endpoint.object_url(&self.bucket, &self.key)
    }

    pub(crate) fn request_auth(&self) -> Auth {
        match &self.auth {
            S3Auth::Unsigned => Auth::None,
            S3Auth::SigV4(signer) => Auth::SigV4(signer.clone()),
        }
    }
}

impl fmt::Display for S3ObjectTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s3://{}/{}", self.bucket, self.key)
    }
}

/// The request URLs of one object; the upload ID only ever lives in a query, which
/// [`RedactedUrl`] never displays
#[derive(Clone, Debug)]
pub(crate) struct ObjectUrls {
    pub(crate) object: RedactedUrl,
    pub(crate) auth: Auth,
}

impl ObjectUrls {
    pub(crate) fn new(target: &S3ObjectTarget) -> Result<Self> {
        Ok(Self {
            object: target.url()?,
            auth: target.request_auth(),
        })
    }

    fn with_query(&self, query: &str) -> Result<RedactedUrl> {
        RedactedUrl::parse(&format!("{}?{query}", self.object.expose()))
    }

    /// `CreateMultipartUpload`
    pub(crate) fn create(&self) -> Result<RedactedUrl> {
        self.with_query("uploads")
    }

    /// `UploadPart`
    pub(crate) fn part(&self, upload: &UploadId, number: PartNumber) -> Result<RedactedUrl> {
        self.with_query(&format!(
            "partNumber={number}&uploadId={}",
            encode_query_component(upload.as_str())
        ))
    }

    /// `CompleteMultipartUpload` and `AbortMultipartUpload`
    pub(crate) fn upload(&self, upload: &UploadId) -> Result<RedactedUrl> {
        self.with_query(&format!(
            "uploadId={}",
            encode_query_component(upload.as_str())
        ))
    }

    /// One `ListParts` page after `marker`
    pub(crate) fn list_parts(
        &self,
        upload: &UploadId,
        marker: Option<PartNumber>,
    ) -> Result<RemoteObject> {
        let marker = marker.map_or(String::new(), |marker| {
            format!("&part-number-marker={marker}")
        });
        Ok(RemoteObject::new(
            self.with_query(&format!(
                "max-parts=1000{marker}&uploadId={}",
                encode_query_component(upload.as_str())
            ))?,
            self.auth.clone(),
        ))
    }

    /// The object itself, for `HeadObject`
    pub(crate) fn remote(&self) -> RemoteObject {
        RemoteObject::new(self.object.clone(), self.auth.clone())
    }
}

/// What `HeadObject` with `x-amz-checksum-mode: ENABLED` reports about an object
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RemoteObjectInfo {
    /// The size in bytes
    pub size: u64,
    /// The ETag, opaque
    pub etag: ETag,
    /// The stored CRC-64/NVME, when the object was written with one
    pub crc64nvme: Option<Crc64Nvme>,
    /// How that checksum covers the object
    pub checksum_type: Option<ChecksumType>,
    /// The version ID, on a versioned bucket
    pub version_id: Option<VersionId>,
    /// User metadata by lowercase name, without the `x-amz-meta-` prefix
    pub metadata: BTreeMap<String, String>,
}

impl RemoteObjectInfo {
    /// The marker of the blob-beam write that created the object, if it carries a valid one
    pub fn write_marker(&self) -> Option<WriteMarker> {
        self.metadata.get(WRITE_MARKER_NAME)?.parse().ok()
    }

    /// Parses the headers of a successful `HeadObject`
    pub(crate) fn from_headers(headers: &HeaderMap) -> Result<Self> {
        let header = |name: &str| {
            headers
                .get(name)
                .map(|value| {
                    value
                        .to_str()
                        .map_err(|_| eyre!("HEAD header {name} is not visible ASCII"))
                })
                .transpose()
        };
        let size = header(CONTENT_LENGTH.as_str())?
            .and_then(parse_decimal)
            .ok_or_else(|| eyre!("HEAD reply has no valid Content-Length"))?;
        let etag = header(ETAG.as_str())?
            .ok_or_else(|| eyre!("HEAD reply has no ETag"))?
            .parse()?;
        let crc64nvme = header(CRC64NVME_HEADER)?
            .map(Crc64Nvme::from_base64)
            .transpose()?;
        let checksum_type = header("x-amz-checksum-type")?.map(str::parse).transpose()?;
        let version_id = header("x-amz-version-id")?
            .map(str::parse)
            .transpose()
            .wrap_err("HEAD reply has a bad x-amz-version-id")?;
        let mut metadata = BTreeMap::new();
        for (name, value) in headers {
            if let Some(name) = name.as_str().strip_prefix(META_PREFIX) {
                // S3 RFC 2047-encodes non-ASCII values; they are kept as sent
                let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
                metadata.insert(name.to_string(), value);
            }
        }
        Ok(Self {
            size,
            etag,
            crc64nvme,
            checksum_type,
            version_id,
            metadata,
        })
    }
}
