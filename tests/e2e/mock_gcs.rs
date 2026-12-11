//! XML objects and JSON listings on the shared test server

use std::path::Path;
use std::sync::Arc;

use blob_beam::checksum::Crc32c;
use blob_beam::{DownloadJob, Fetcher, SourceResolver, Transport, Verification};
use serde_json::{Value, json};

use crate::server::{Logged, Reply, TestServer};
use crate::support::{config, transport_config};

pub async fn server(
    handler: impl Fn(&Logged) -> Option<Reply> + Send + Sync + 'static,
) -> TestServer {
    let server = TestServer::start().await;
    server.state.lock().unwrap().custom = Some(Arc::new(handler));
    server
}

pub fn reader(server: &TestServer) -> Fetcher {
    let transport = Transport::with_gcs_emulator(transport_config(), server.addr).unwrap();
    let mut config = config();
    config.concurrency = 1.try_into().unwrap();
    config.retry.max_retries = 0;
    Fetcher::with_transport(transport, config, blob_beam::engine::silent())
}

pub fn job(key: &str, dest: &Path, size: Option<u64>) -> DownloadJob {
    let source = format!("gs://bucket/{key}").parse().unwrap();
    DownloadJob {
        object: SourceResolver::default().resolve(&source).unwrap(),
        size,
        dest: dest.into(),
        force: false,
        verification: Verification::None,
    }
}

pub fn item(name: &str, body: &[u8]) -> Value {
    json!({"bucket":"bucket","name":name,"size":body.len().to_string(),"generation":"17","crc32c":Crc32c::of(body).to_string(),"metadata":{"label":"abc"}})
}

pub fn object(request: &Logged, body: &[u8], generation: u64, crc: Crc32c) -> Reply {
    let reply = match request.range() {
        Some((start, end)) => Reply::new(206, body[start as usize..=end as usize].to_vec()).header(
            "Content-Range",
            &format!("bytes {start}-{end}/{}", body.len()),
        ),
        None => Reply::new(200, body.to_vec()),
    };
    reply
        .header("x-goog-generation", &generation.to_string())
        .header("x-goog-stored-content-length", &body.len().to_string())
        .header("x-goog-hash", &format!("md5=ignored,crc32c={crc}"))
}
