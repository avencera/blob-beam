//! Public transport selection, attribution and opt-in GCE proof

use crate::{gcs_grpc::live::cloud, mock_gcs, support};
use blob_beam::checksum::Crc32c;
use blob_beam::gcs::{DirectPathPeer, GcsBucketTarget, GcsRoute, GcsSelection, GcsTransportMode};
use blob_beam::gcs_auth::{BearerAuth, GcsAuth};
use blob_beam::upload::{
    self, ContentDigest, GcsWritePolicy, ObjectMetadata, StateDir, UploadJob, UploadMethod,
    UploadOutcome, UploadSource, UploadTarget, Uploader, WritePrecondition,
};
use blob_beam::{
    DownloadJob, FetchConfig, Fetcher, SourceResolver, Transport, TransportConfig, Verification,
};
use std::fs;

#[tokio::test]
async fn strict_never_sends_to_an_emulator_and_auto_counts_http() {
    let server =
        mock_gcs::server(|req| Some(mock_gcs::object(req, b"abc", 17, Crc32c::of(b"abc")))).await;
    let dir = tempfile::tempdir().unwrap();
    let job = mock_gcs::job("file", &dir.path().join("file"), Some(3));
    let mut config = support::transport_config();
    config.gcs_transport = "grpc-directpath".parse().unwrap();
    let transport = Transport::with_gcs_emulator(config, server.addr).unwrap();
    let reader = Fetcher::with_transport(
        transport.clone(),
        support::config(),
        blob_beam::engine::silent(),
    );
    assert!(reader.download(&job).await.is_err());
    assert_eq!(transport.gcs_routes(), Default::default());
    let reader = mock_gcs::reader(&server);
    reader.download(&job).await.unwrap();
    let stats = reader.transport().gcs_routes();
    assert_eq!(stats.last_route, Some(GcsRoute::Http));
    assert_eq!((stats.http.read_rpcs, stats.http.read_bytes), (1, 3));
    assert_eq!(stats.direct_path_alts, Default::default());
    assert_eq!(stats.grpc_tls, Default::default());
}

fn transport(gcs_transport: GcsTransportMode) -> Transport {
    Transport::new(TransportConfig {
        gcs_transport,
        ..Default::default()
    })
    .unwrap()
}

fn writer(transport: Transport, dir: &std::path::Path) -> Uploader {
    let cfg = crate::upload::config_in(StateDir::new(dir).unwrap(), 8 << 20, 1 << 20);
    Uploader::with_transport(transport, cfg, upload::silent())
}

async fn put(
    writer: &Uploader,
    target: &blob_beam::gcs::GcsObjectTarget,
    path: &std::path::Path,
    data: &[u8],
) -> UploadMethod {
    fs::write(path, data).unwrap();
    let job = writer
        .prepare(UploadJob {
            target: UploadTarget::gcs(
                target.clone(),
                GcsWritePolicy::Write(WritePrecondition::IfAbsent),
            ),
            source: UploadSource::open(path).unwrap(),
            metadata: ObjectMetadata::new(),
            digest: ContentDigest::None,
        })
        .unwrap();
    let report = writer.upload(&job).await.unwrap();
    let UploadOutcome::GcsUploaded { receipt, .. } = report.outcome else {
        panic!("no confirmed generation")
    };
    assert_eq!(receipt.crc32c(), Crc32c::of(data));
    assert!(report.cleanup_pending.is_none());
    report.method
}

#[tokio::test]
#[ignore = "requires the disposable GCE controller, attached account and gcloud"]
async fn gce_data() {
    let run = std::env::var("BB_GCS_GCE_RUN").unwrap();
    let id = run.strip_prefix("bbgcs-").unwrap();
    assert!(id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()));
    let bucket_name = format!("{run}-data");
    let disabled = std::env::var("GOOGLE_CLOUD_DISABLE_DIRECT_PATH").is_ok_and(|s| s == "true");
    let GcsAuth::Bearer(BearerAuth::MetadataOrUnsigned(probe)) =
        GcsAuth::discover(&|name| std::env::var(name).ok())
            .unwrap()
            .auth
    else {
        panic!("expected metadata ADC")
    };
    let provider = probe.provider().await.unwrap().unwrap();
    let auth = GcsAuth::Bearer(BearerAuth::Provider(provider));
    let bucket = GcsBucketTarget::new(bucket_name.parse().unwrap(), auth.clone());
    let mode = if disabled {
        GcsTransportMode::Grpc
    } else {
        GcsTransportMode::GrpcDirectPath
    };
    let shared = transport(mode);
    let dir = tempfile::tempdir().unwrap();
    let uploader = writer(shared.clone(), &dir.path().join("state"));
    let name = if disabled { "disabled" } else { "direct" };
    let data = crate::support::data(65536, 42);
    let target = bucket.object(name.parse().unwrap());
    let input = dir.path().join("input");
    assert!(matches!(
        put(&uploader, &target, &input, &data).await,
        UploadMethod::Single
    ));
    let source = SourceResolver {
        gcs_auth: auth,
        ..Default::default()
    }
    .resolve_gcs(target.identity(), GcsSelection::Current)
    .unwrap();
    let fetch = Fetcher::with_transport(
        shared.clone(),
        FetchConfig::default(),
        blob_beam::engine::silent(),
    );
    let job = DownloadJob {
        object: source,
        dest: dir.path().join("read"),
        size: Some(data.len() as u64),
        force: false,
        verification: Verification::None,
    };
    fetch.download(&job).await.unwrap();
    assert!(fs::read(job.dest).unwrap() == data);
    let url = format!("gs://{bucket_name}/{name}");
    assert!(cloud(&["storage", "cat", &url]).await == data);
    let crc = cloud(&[
        "storage",
        "objects",
        "describe",
        &url,
        "--format=value(crc32c_hash)",
    ])
    .await;
    assert_eq!(
        std::str::from_utf8(&crc).unwrap().trim(),
        Crc32c::of(&data).to_string()
    );
    let stats = shared.gcs_routes();
    let (active, inactive) = if disabled {
        (stats.grpc_tls, stats.direct_path_alts)
    } else {
        (stats.direct_path_alts, stats.grpc_tls)
    };
    assert_eq!(inactive, Default::default());
    assert_eq!(stats.http, Default::default());
    assert_eq!((active.read_bytes, active.write_bytes), (65536, 65536));
    assert_eq!((active.read_rpcs, active.write_rpcs), (1, 1));
    let peer = match stats.last_direct_peer {
        Some(DirectPathPeer::Ipv4) => "34.126.0.0/18",
        Some(DirectPathPeer::Ipv6) => "2001:4860:8040::/42",
        None => "none",
    };
    if disabled {
        assert_eq!(peer, "none");
        assert_eq!(
            (stats.ads_streams, stats.rls_requests, stats.alts_dials),
            (0, 0, 0)
        );
    } else {
        assert_ne!(peer, "none");
        assert!(stats.ads_streams > 0 && stats.rls_requests >= 2 && stats.alts_dials > 0);
    }
    let mut staging = false;
    if disabled {
        assert!(uploader.gcs_staging_compatible(&bucket).await.unwrap());
        let http = writer(transport(GcsTransportMode::Http), &dir.path().join("http"));
        let dest = bucket.object("guarded".parse().unwrap());
        let bytes = vec![42; 10 * 1024 * 1024 + 17];
        assert!(matches!(
            put(&http, &dest, &input, &bytes).await,
            UploadMethod::Composed { .. }
        ));
        assert!(cloud(&["storage", "cat", &format!("gs://{bucket_name}/guarded")]).await == bytes);
        staging = true;
    }
    if disabled {
        assert_eq!((stats.alts_record, stats.bound_calls), (None, 0))
    } else {
        assert_eq!(stats.alts_record, Some("ALTSRP_GCM_AES128_REKEY"));
        assert!(stats.bound_calls >= 2)
    }
    let result = serde_json::json!({
        "mode":name,"peer":peer,"ads":stats.ads_streams,"rls":stats.rls_requests,"dials":stats.alts_dials,
        "record":stats.alts_record.unwrap_or("none"),"bound_calls":stats.bound_calls,
        "direct_read":stats.direct_path_alts.read_bytes,"direct_write":stats.direct_path_alts.write_bytes,
        "tls_read":stats.grpc_tls.read_bytes,"tls_write":stats.grpc_tls.write_bytes,
        "http":stats.http.read_bytes+stats.http.write_bytes,"crc32c":Crc32c::of(&data).to_string(),
        "staging":staging,"verified":true
    });
    fs::write(format!("{name}.json"), result.to_string()).unwrap();
}
