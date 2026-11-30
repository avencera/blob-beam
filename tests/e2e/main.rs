//! End-to-end tests against an in-process HTTP/1.1 server

#[cfg(feature = "cli")]
mod cli;
mod download;
mod manifest;
mod s3;
mod server;
mod stage;
mod support;
