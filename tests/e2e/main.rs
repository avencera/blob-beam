//! End-to-end tests against in-process HTTP/1.1 servers: a generic object server and a mock S3

mod bulk_upload;
#[cfg(feature = "cli")]
mod cli;
mod crc64;
mod download;
mod manifest;
mod mock_s3;
mod resume;
mod s3;
mod server;
mod stage;
mod support;
mod upload;
mod write;
