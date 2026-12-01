//! The bucket a bench run writes to, and the few requests the harness sends itself: deleting
//! test objects and reading back an upload's CRC-64/NVME

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use blob_beam::checksum::{CRC64NVME_HEADER, Crc64Nvme};
use blob_beam::sigv4::{AmzDate, AwsCredentials, PayloadHash, S3Signer};
use blob_beam::source::{Addressing, BucketName, S3Endpoint, S3Key};
use eyre::{Result, WrapErr, bail};
use http::HeaderMap;
use reqwest::blocking::Client;
use url::Url;

/// A bucket on AWS or an S3-compatible endpoint, with the credentials requests sign with
#[derive(Clone)]
pub struct S3Store {
    endpoint: S3Endpoint,
    bucket: BucketName,
    signer: S3Signer,
    http: Client,
    /// Set once a delete left a delete marker, so the warning prints once per run
    versioned: Arc<AtomicBool>,
}

impl S3Store {
    pub fn new(
        endpoint_url: Option<&Url>,
        region: &str,
        bucket: BucketName,
        credentials: AwsCredentials,
    ) -> Result<Self> {
        let endpoint = S3Endpoint::new(endpoint_url.map(Url::as_str), region, Addressing::Auto)?;
        let http = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .wrap_err("building the HTTP client")?;
        Ok(Self {
            endpoint,
            bucket,
            signer: S3Signer::new(credentials, region),
            http,
            versioned: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn endpoint_url(&self) -> Option<&Url> {
        self.endpoint.endpoint_url.as_ref()
    }

    /// `s3://bucket/key`, as every CLI takes it
    pub fn s3_url(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.bucket)
    }

    fn signed(&self, method: &str, key: &str, extra: HeaderMap) -> Result<(Url, HeaderMap)> {
        let key: S3Key = key.parse()?;
        let url = self
            .endpoint
            .object_url(&self.bucket, &key)?
            .expose()
            .clone();
        let mut headers = extra;
        self.signer.sign_request(
            method,
            &url,
            &mut headers,
            PayloadHash::Unsigned,
            &AmzDate::now(),
        )?;
        Ok((url, headers))
    }

    /// Deletes `key`; a key that is already gone counts as deleted
    pub fn delete(&self, key: &str) -> Result<()> {
        let (url, headers) = self.signed("DELETE", key, HeaderMap::new())?;
        let response = self
            .http
            .delete(url)
            .headers(headers)
            .send()
            .wrap_err_with(|| format!("deleting {}", self.s3_url(key)))?;
        let status = response.status();
        // a versioned bucket only hides the object behind a delete marker, and its versions
        // stay stored (and billed) until a lifecycle rule or someone with version rights
        // removes them
        if response
            .headers()
            .get("x-amz-delete-marker")
            .is_some_and(|value| value.as_bytes() == b"true")
            && !self.versioned.swap(true, Ordering::Relaxed)
        {
            eprintln!(
                "bench: warning: s3://{} is versioned; deleted test objects leave noncurrent versions behind",
                self.bucket
            );
        }
        if status.is_success() || status == http::StatusCode::NOT_FOUND {
            return Ok(());
        }
        bail!("deleting {} answered {status}", self.s3_url(key))
    }

    /// The object's full-object CRC-64/NVME from a checksum-mode `HeadObject`, if it has one
    pub fn head_crc(&self, key: &str) -> Result<Option<Crc64Nvme>> {
        let mut extra = HeaderMap::new();
        extra.insert("x-amz-checksum-mode", "ENABLED".parse()?);
        let (url, headers) = self.signed("HEAD", key, extra)?;
        let response = self
            .http
            .head(url)
            .headers(headers)
            .send()
            .wrap_err_with(|| format!("HEAD {}", self.s3_url(key)))?;
        if !response.status().is_success() {
            bail!("HEAD {} answered {}", self.s3_url(key), response.status());
        }
        response
            .headers()
            .get(CRC64NVME_HEADER)
            .map(|value| Crc64Nvme::from_base64(value.to_str()?))
            .transpose()
    }
}
