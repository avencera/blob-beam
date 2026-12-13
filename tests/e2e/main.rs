//! End-to-end tests against in-process HTTP/1.1 servers: a generic object server, a mock S3
//! and a mock Google token endpoint and metadata server

mod bulk_upload;
#[cfg(feature = "cli")]
mod cli;
mod crc64;
mod dns_pool;
mod download;
#[cfg(feature = "gcs-grpc")]
mod gcs_alts;
mod gcs_auth;
#[cfg(feature = "gcs-grpc")]
mod gcs_direct;
#[cfg(feature = "gcs-grpc")]
mod gcs_grpc;
#[cfg(all(feature = "cli", feature = "gcs-grpc", target_os = "linux"))]
mod gcs_live;
mod gcs_mpu;
mod gcs_read;
mod gcs_write;
mod growing;
mod list_objects;
mod manifest;
mod mock_gcp;
mod mock_gcs;
mod mock_s3;
mod object_reply;
mod resume;
mod s3;
mod server;
mod sink;
mod skip_matching;
mod stage;
mod stream_upload;
mod support;
mod upload;
mod write;
mod write_path;
