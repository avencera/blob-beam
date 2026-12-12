//! Storage v2 over TLS, with per-call credentials and bounded streaming

mod pool;
mod read;
pub(crate) use read::Sink;
pub(crate) mod wire;
pub(crate) mod write;

use std::sync::Arc;
use std::time::SystemTime;

use eyre::{Result, ensure, eyre};
use http::{HeaderMap, StatusCode, uri::PathAndQuery};
use prost::Message;
use tokio::time::timeout;
use tonic::{Code, Request, Status, client::Grpc, metadata::MetadataValue, transport::Channel};
use tonic_prost::ProstCodec;

use super::{GcsBucketName, GcsSelection, GcsSnapshot, Generation};
use crate::checksum::Crc32c;
use crate::gcs_auth::GcsTokenProvider;
use crate::retry::AttemptError;
use crate::sigv4::encode_query_component;
use crate::source::{BearerToken, GcsObject};
use crate::transport::{ObjectReply, StatusError};
use crate::types::RedactedUrl;
use crate::upload::GcsInfo;
use pool::Lane;
pub(crate) use pool::Pool;
use wire::storage::{GetObjectRequest, ListObjectsRequest, ListObjectsResponse, Object};

#[derive(Clone)]
pub(crate) struct Client {
    pub(crate) pool: Arc<Pool>,
    pub(crate) provider: Option<GcsTokenProvider>,
}

fn bucket_name(bucket: &GcsBucketName) -> String {
    format!("projects/_/buckets/{bucket}")
}

fn params(bucket: &GcsBucketName, bidi: bool, routing: Option<&str>) -> String {
    let resource = bucket_name(bucket);
    let value = if bidi {
        resource
    } else {
        encode_query_component(&resource)
    };
    let mut params = format!("bucket={value}");
    if let Some(token) = routing {
        params.push_str("&routing_token=");
        params.push_str(&encode_query_component(token));
    }
    params
}

fn request<T>(message: T, params: &str, token: Option<&BearerToken>) -> Request<T> {
    let mut req = Request::new(message);
    let mut routing = MetadataValue::try_from(params).expect("escaped routing header");
    routing.set_sensitive(true);
    req.metadata_mut().insert("x-goog-request-params", routing);
    if let Some(token) = token {
        let mut value =
            MetadataValue::try_from(token.header_value().as_bytes()).expect("checked token");
        value.set_sensitive(true);
        req.metadata_mut().insert("authorization", value);
    }
    req
}

fn path(method: &'static str) -> PathAndQuery {
    format!("/google.storage.v2.Storage/{method}")
        .parse()
        .expect("static RPC path")
}

fn transient(code: Code) -> bool {
    matches!(
        code,
        Code::Unavailable
            | Code::DeadlineExceeded
            | Code::ResourceExhausted
            | Code::Internal
            | Code::Unknown
            | Code::Cancelled
    )
}

fn failure(code: Code) -> AttemptError {
    let message = format!("Cloud Storage gRPC returned {code:?}");
    if transient(code) {
        AttemptError::transient(message)
    } else {
        AttemptError::fatal(eyre!(message))
    }
}

fn detail<T: Message + Default>(status: &Status, name: &str) -> Option<T> {
    let rich = wire::status::Status::decode(status.details()).ok()?;
    if rich.code != status.code() as i32 {
        return None;
    }
    let url = format!("type.googleapis.com/{name}");
    let mut entries = rich.details.iter().filter(|d| d.type_url == url);
    let entry = entries.next()?;
    if entries.next().is_some() {
        return None;
    }
    T::decode(entry.value.as_slice()).ok()
}

impl Client {
    async fn token(&self) -> Result<Option<BearerToken>, AttemptError> {
        match &self.provider {
            Some(provider) => Ok(Some(provider.token().await?)),
            None => Ok(None),
        }
    }

    async fn refresh(&self, refused: Option<&BearerToken>) -> Result<BearerToken, AttemptError> {
        if let (Some(provider), Some(refused)) = (&self.provider, refused)
            && let Some(new) = provider.force_refresh(refused).await?
            && new != *refused
        {
            return Ok(new);
        }
        Err(failure(Code::Unauthenticated))
    }

    async fn timed<T>(&self, op: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
        timeout(self.pool.timeout, op)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("GCS RPC stalled")))
    }

    // readiness failures precede dispatch, so a publication can safely be attempted again
    async fn ready(&self, grpc: &mut Grpc<Channel>) -> Result<(), AttemptError> {
        timeout(self.pool.timeout, grpc.ready())
            .await
            .map_err(|_| failure(Code::DeadlineExceeded))?
            .map_err(|_| failure(Code::Unavailable))
    }

    async fn unary<M: Message + Clone + 'static, R: Message + Default + 'static>(
        &self,
        bucket: &GcsBucketName,
        method: &'static str,
        message: M,
    ) -> Result<R, RpcError> {
        let mut token = self.token().await?;
        let params = params(bucket, false, None);
        let mut refreshed = false;
        loop {
            let (mut grpc, permit) = self.pool.acquire(Lane::Control).await;
            let req = request(message.clone(), &params, token.as_ref());
            self.ready(&mut grpc).await?;
            let result = self
                .timed(grpc.unary(req, path(method), ProstCodec::default()))
                .await;
            drop(permit);
            match result {
                Ok(reply) => return Ok(reply.into_inner()),
                Err(e) if e.code() == Code::Unauthenticated && !refreshed => {
                    token = Some(self.refresh(token.as_ref()).await?);
                    refreshed = true;
                }
                Err(e) => return Err(RpcError::Status(e)),
            }
        }
    }

    pub(crate) async fn get(
        &self,
        id: &GcsObject,
        selection: &GcsSelection,
        url: &RedactedUrl,
    ) -> Result<ObjectReply<GcsInfo>, AttemptError> {
        let (generation, if_generation_match) = version(selection);
        let req = GetObjectRequest {
            bucket: bucket_name(&id.bucket),
            object: id.object.to_string(),
            generation,
            if_generation_match,
        };
        let reply: Result<Object, _> = self.unary(&id.bucket, "GetObject", req).await;
        let status = |code| {
            StatusError::new(
                code,
                url,
                &HeaderMap::new(),
                None,
                "GCS GetObject",
                SystemTime::now(),
            )
        };
        match reply {
            Ok(obj) => {
                let info = obj
                    .info(id, selection.generation())
                    .map_err(AttemptError::Fatal)?;
                Ok(ObjectReply::Found(info))
            }
            Err(RpcError::Status(s)) if s.code() == Code::NotFound => {
                Ok(ObjectReply::Missing(status(StatusCode::NOT_FOUND)))
            }
            Err(RpcError::Status(s)) if s.code() == Code::PermissionDenied => {
                Ok(ObjectReply::Forbidden(status(StatusCode::FORBIDDEN)))
            }
            Err(e) => Err(e.attempt()),
        }
    }

    pub(crate) async fn snapshot(
        &self,
        id: &GcsObject,
        selection: &GcsSelection,
        url: &RedactedUrl,
    ) -> Result<ObjectReply<GcsSnapshot>, AttemptError> {
        self.get(id, selection, url)
            .await?
            .try_map(|info| {
                let snapshot = snapshot(id.clone(), info)?;
                if let GcsSelection::Listed(listed) = selection {
                    ensure!(
                        snapshot.stored_size == listed.stored_size
                            && snapshot.crc32c == listed.crc32c
                            && snapshot.encoding == listed.encoding,
                        "GCS response disagrees with listing"
                    );
                }
                Ok(snapshot)
            })
            .map_err(AttemptError::Fatal)
    }

    pub(crate) async fn list(
        &self,
        bucket: &GcsBucketName,
        prefix: &str,
        page_token: &str,
    ) -> Result<(Vec<GcsSnapshot>, Option<String>), AttemptError> {
        let req = ListObjectsRequest {
            parent: bucket_name(bucket),
            prefix: prefix.into(),
            page_token: page_token.into(),
            page_size: 100,
        };
        let page: ListObjectsResponse = self
            .unary(bucket, "ListObjects", req)
            .await
            .map_err(RpcError::attempt)?;
        let objects = page
            .objects
            .into_iter()
            .map(|o| {
                let id = GcsObject {
                    bucket: bucket.clone(),
                    object: o.name.parse()?,
                };
                let info = o.info(&id, None)?;
                snapshot(id, info)
            })
            .collect::<Result<_>>()
            .map_err(AttemptError::Fatal)?;
        Ok((
            objects,
            (!page.next_page_token.is_empty()).then_some(page.next_page_token),
        ))
    }
}

enum RpcError {
    Local(AttemptError),
    Status(Status),
}

impl From<AttemptError> for RpcError {
    fn from(value: AttemptError) -> Self {
        Self::Local(value)
    }
}

impl RpcError {
    fn attempt(self) -> AttemptError {
        match self {
            Self::Local(e) => e,
            Self::Status(s) => failure(s.code()),
        }
    }
}

fn version(selection: &GcsSelection) -> (i64, Option<i64>) {
    match selection {
        GcsSelection::Current => (0, None),
        GcsSelection::Pinned(g) => (g.get() as i64, None),
        GcsSelection::Listed(snapshot) => (0, Some(snapshot.generation.get() as i64)),
    }
}

impl Object {
    pub(crate) fn info(self, id: &GcsObject, pin: Option<Generation>) -> Result<GcsInfo> {
        let generation = Generation::try_from(u64::try_from(self.generation)?)?;
        ensure!(
            self.bucket == bucket_name(&id.bucket)
                && self.name == id.object.as_str()
                && pin.is_none_or(|g| g == generation),
            "GCS reply identifies a different object or generation"
        );
        let size = u64::try_from(self.size)?;
        ensure!(size <= 5 << 40, "invalid GCS size");
        let content = [
            ("content-type", self.content_type),
            ("content-encoding", self.content_encoding),
            ("content-language", self.content_language),
            ("content-disposition", self.content_disposition),
            ("cache-control", self.cache_control),
        ]
        .into_iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| (k.into(), v))
        .collect();
        Ok(GcsInfo {
            generation,
            size,
            crc32c: self.checksums.and_then(|c| c.crc32c).map(Crc32c::from_u32),
            metadata: self.metadata,
            content,
        })
    }
}

fn snapshot(identity: GcsObject, info: GcsInfo) -> Result<GcsSnapshot> {
    let crc32c = info.crc32c.ok_or_else(|| eyre!("missing GCS CRC32C"))?;
    ensure!(
        info.size != 0 || crc32c == Crc32c::default(),
        "empty object CRC32C mismatch"
    );
    Ok(GcsSnapshot {
        identity,
        generation: info.generation,
        stored_size: info.size,
        crc32c,
        encoding: info
            .content
            .get("content-encoding")
            .and_then(|v| super::http::normalize_encoding(v)),
        metadata: info.metadata,
    })
}

#[cfg(test)]
mod tests {
    use super::{params, request};
    use crate::source::BearerToken;
    #[test]
    fn method_specific_routing_and_sensitive_headers() {
        let bucket = "example".parse().unwrap();
        assert_eq!(
            params(&bucket, false, None),
            "bucket=projects%2F_%2Fbuckets%2Fexample"
        );
        let route = params(&bucket, true, Some("secret/+?&="));
        assert_eq!(
            route,
            "bucket=projects/_/buckets/example&routing_token=secret%2F%2B%3F%26%3D"
        );
        let req = request((), &route, Some(&BearerToken::parse("credential").unwrap()));
        let debug = format!("{req:?}");
        assert!(!debug.contains("secret") && !debug.contains("credential"));
        assert!(req.metadata().get("authorization").unwrap().is_sensitive());
    }
}
