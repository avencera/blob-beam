//! Cloud Storage object identity, version selection and HTTP reads

pub(crate) mod http;
pub(crate) mod listing;
mod types;

pub use types::{
    GcsBucketName, GcsBucketTarget, GcsKey, GcsObjectTarget, GcsPrefix, GcsPrefixUrl, GcsSelection,
    GcsSnapshot, Generation,
};

/// Requested Cloud Storage transport
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub enum GcsTransportMode {
    /// Select a supported route
    #[default]
    Auto,
    /// Require gRPC support
    Grpc,
    /// Require HTTP
    Http,
}

impl std::str::FromStr for GcsTransportMode {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> eyre::Result<Self> {
        match raw {
            "auto" => Ok(Self::Auto),
            "grpc" => Ok(Self::Grpc),
            "http" => Ok(Self::Http),
            _ => eyre::bail!("expected auto, grpc or http"),
        }
    }
}

impl GcsTransportMode {
    pub(crate) fn supported(self) -> eyre::Result<()> {
        if self == Self::Grpc {
            eyre::bail!(
                "GCS gRPC support is unavailable in this build, use HTTP or a build with gRPC support"
            );
        }
        Ok(())
    }
}

/// A write or multipart administration request for a read-only target
#[derive(Debug)]
pub struct UnsupportedGcsWrite;

impl std::fmt::Display for UnsupportedGcsWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("gs:// supports downloads only, use an s3:// target for uploads")
    }
}

impl std::error::Error for UnsupportedGcsWrite {}

/// The actual route for a Cloud Storage request
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GcsRoute {
    /// Cloud Storage XML or JSON API
    Http,
    /// Storage gRPC over TLS
    GrpcTls,
    /// Storage gRPC over DirectPath
    DirectPath,
}
