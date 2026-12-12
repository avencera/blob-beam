//! Storage v2 over TLS or ALTS, with per-call credentials and bounded streaming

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
use tonic::{Code, Request, Status, client::Grpc, metadata::MetadataValue};
use tonic_prost::ProstCodec;

use super::{GcsBucketName, GcsSelection, GcsSnapshot, Generation};
use crate::checksum::Crc32c;
use crate::gcs_auth::BearerAuth;
use crate::retry::AttemptError;
use crate::sigv4::encode_query_component;
use crate::source::{BearerToken, GcsObject};
use crate::transport::{ObjectReply, StatusError};
use crate::types::RedactedUrl;
use crate::upload::GcsInfo;
use pool::Lane;
pub(crate) use pool::Pool;
use wire::storage::{GetObjectRequest, ListObjectsRequest, ListObjectsResponse, Object};

#[derive(Clone, Copy)]
enum Replay {
    Read,
    Rejected,
    Never,
}

impl Replay {
    fn publication(guarded: bool) -> Self {
        if guarded { Self::Rejected } else { Self::Never }
    }

    fn permits(self, code: Code) -> bool {
        match self {
            Self::Read => transient(code) || code == Code::Unauthenticated,
            Self::Rejected => code == Code::Unauthenticated,
            Self::Never => false,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Client {
    pub(crate) pool: Arc<Pool>,
    pub(crate) direct: Option<Arc<super::direct::Router>>,
    pub(crate) auth: Option<BearerAuth>,
}

pub(super) fn bucket_name(bucket: &GcsBucketName) -> String {
    format!("projects/_/buckets/{bucket}")
}

pub(super) fn params(bucket: &GcsBucketName, bidi: bool, routing: Option<&str>) -> String {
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

pub(super) fn route<T>(req: &mut Request<T>, params: &str) {
    let mut routing = MetadataValue::try_from(params).expect("escaped routing header");
    routing.set_sensitive(true);
    req.metadata_mut().insert("x-goog-request-params", routing);
}

fn request<T>(message: T, params: &str, token: Option<&BearerToken>) -> Request<T> {
    let mut req = Request::new(message);
    route(&mut req, params);
    if let Some(token) = token {
        let mut value =
            MetadataValue::try_from(token.header_value().as_bytes()).expect("checked token");
        value.set_sensitive(true);
        req.metadata_mut().insert("authorization", value);
    }
    req
}

pub(super) fn path(method: &'static str) -> PathAndQuery {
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
        match &self.auth {
            Some(source) => Ok(source.token().await?),
            None => Ok(None),
        }
    }

    async fn refresh(
        &self,
        refused: Option<&BearerToken>,
    ) -> Result<Option<BearerToken>, AttemptError> {
        let (Some(source), Some(refused)) = (&self.auth, refused) else {
            return Err(failure(Code::Unauthenticated));
        };
        match source {
            BearerAuth::Provider(provider) => match provider.force_refresh(refused).await? {
                Some(new) if new != *refused => Ok(Some(new)),
                _ => Err(failure(Code::Unauthenticated)),
            },
            BearerAuth::MetadataOrUnsigned(probe) => match probe.replace(refused).await? {
                Some(new) if new != *refused => Ok(Some(new)),
                Some(_) => Err(failure(Code::Unauthenticated)),
                // optional metadata lost its service account; fall back to unsigned like HTTP
                None => Ok(None),
            },
        }
    }

    async fn timed<T>(&self, op: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
        timeout(self.pool.timeout, op)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("GCS RPC stalled")))
    }

    async fn acquire(
        &self,
        lane: Lane,
        bucket: &GcsBucketName,
        method: &str,
        params: &str,
    ) -> Result<pool::Call, AttemptError> {
        if let Some(router) = &self.direct {
            for _ in 0..2 {
                let Some(selected) = router
                    .select(bucket, method, params, self.pool.strict)
                    .await
                else {
                    break;
                };
                let call = self.pool.acquire(lane, Some(selected)).await;
                // the route may have rotated while admission waited for a permit
                if call
                    .backend
                    .as_ref()
                    .is_some_and(super::direct::Backend::current)
                {
                    return Ok(call);
                }
            }
        }
        if self.pool.strict {
            return Err(AttemptError::fatal(eyre!(
                "Cloud Storage DirectPath unavailable"
            )));
        }
        Ok(self.pool.acquire(lane, None).await)
    }

    // readiness failures precede dispatch, so a publication can safely be attempted again
    async fn ready(&self, grpc: &mut Grpc<super::direct::Payload>) -> Result<(), AttemptError> {
        timeout(self.pool.timeout, grpc.ready())
            .await
            .map_err(|_| failure(Code::DeadlineExceeded))?
            .map_err(|_| failure(Code::Unavailable))
    }

    async fn unary<M: Message + Clone + 'static, R: Message + Default + 'static>(
        &self,
        bucket: &GcsBucketName,
        method: &'static str,
        replay: Replay,
        message: M,
    ) -> Result<R, RpcError> {
        let mut token = self.token().await?;
        let params = params(bucket, false, None);
        let mut refreshed = false;
        let mut tls_only = false;
        loop {
            let mut call = if tls_only {
                self.pool.acquire(Lane::Control, None).await
            } else {
                self.acquire(Lane::Control, bucket, method, &params).await?
            };
            let req = request(message.clone(), &params, token.as_ref());
            self.ready(&mut call.grpc).await?;
            let result = self
                .timed(call.grpc.unary(req, path(method), ProstCodec::default()))
                .await;
            drop(call.permit);
            if let Some(backend) = &call.backend {
                match &result {
                    Ok(reply) => backend.report(reply.metadata()),
                    Err(s) => {
                        log::debug!(target:"blob_beam::directpath","unary {}",s.code() as i32);
                        if transient(s.code()) || s.code() == Code::Unauthenticated {
                            backend.failed(s.code())
                        }
                    }
                }
            }
            match result {
                Ok(reply) => return Ok(reply.into_inner()),
                Err(e)
                    if call.backend.is_some() && !self.pool.strict && replay.permits(e.code()) =>
                {
                    token = self.token().await?;
                    tls_only = true;
                }
                Err(e)
                    if call.backend.is_none()
                        && e.code() == Code::Unauthenticated
                        && !refreshed =>
                {
                    token = self.refresh(token.as_ref()).await?;
                    refreshed = true;
                    // never replay an unguarded TLS publication onto ALTS if DirectPath recovers
                    if matches!(replay, Replay::Never) {
                        tls_only = true;
                    }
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
        let reply: Result<Object, _> = self.unary(&id.bucket, "GetObject", Replay::Read, req).await;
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
            .unary(bucket, "ListObjects", Replay::Read, req)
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

    #[tokio::test]
    async fn optional_metadata_recovers_to_unsigned_on_unauthenticated() -> eyre::Result<()> {
        use super::{Client, Pool};
        use crate::TransportConfig;
        use crate::gcs_auth::{BearerAuth, MetadataProbe, MetadataServer};
        use hyper::server::conn::http2;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use std::convert::Infallible;
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tonic::{Status, body::Body};

        let meta = TcpListener::bind("127.0.0.1:0").await?;
        let meta_addr = meta.local_addr()?;
        let meta_task = tokio::spawn(async move {
            // first request returns a token; second returns 404 simulating removed default SA
            for (status, body) in [
                (
                    "200 OK",
                    r#"{"access_token":"old","token_type":"Bearer","expires_in":3600}"#,
                ),
                ("404 Not Found", "no service account"),
            ] {
                let (mut socket, _) = meta.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let reply = format!(
                    "HTTP/1.1 {status}\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(reply.as_bytes()).await;
            }
        });

        let storage = TcpListener::bind("127.0.0.1:0").await?;
        let storage_addr = storage.local_addr()?;
        let seen_auth: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let seen = seen_auth.clone();
        let storage_task = tokio::spawn(async move {
            let (socket, _) = storage.accept().await.unwrap();
            let service = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                let seen = seen.clone();
                async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .map(|v| v.to_str().unwrap().to_owned());
                    let mut log = seen.lock().unwrap();
                    let first = log.is_empty();
                    log.push(auth);
                    let status = if first {
                        Status::unauthenticated("expired")
                    } else {
                        Status::not_found("unsigned reached storage")
                    };
                    Ok::<_, Infallible>(status.into_http::<Body>())
                }
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });

        let probe = MetadataProbe::new(MetadataServer::new(&format!("http://{meta_addr}"))?);
        let client = Client {
            direct: None,
            pool: Arc::new(Pool::with_metrics(
                Default::default(),
                &TransportConfig::default(),
                Some(storage_addr),
            )),
            auth: Some(BearerAuth::MetadataOrUnsigned(probe)),
        };
        let bucket = "bucket".parse()?;
        let err = client.bucket(&bucket).await.unwrap_err();
        assert!(format!("{err:?}").contains("NotFound"));
        assert_eq!(
            *seen_auth.lock().unwrap(),
            vec![Some("Bearer old".to_owned()), None]
        );
        meta_task.await?;
        storage_task.abort();
        Ok(())
    }
}
