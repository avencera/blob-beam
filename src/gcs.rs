//! Cloud Storage object identity, version selection and transport selection

#[cfg(feature = "gcs-grpc")]
pub(crate) mod direct;
#[cfg(feature = "gcs-grpc")]
pub(crate) mod grpc;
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
    /// Require gRPC over TLS
    GrpcTls,
    /// Require gRPC over TLS with bidirectional range reads
    GrpcBidi,
    /// Require HTTP
    Http,
}

impl std::str::FromStr for GcsTransportMode {
    type Err = eyre::Report;
    fn from_str(raw: &str) -> eyre::Result<Self> {
        match raw {
            "auto" => Ok(Self::Auto),
            "grpc" => Ok(Self::Grpc),
            "grpc-tls" => Ok(Self::GrpcTls),
            "grpc-bidi" => Ok(Self::GrpcBidi),
            "http" => Ok(Self::Http),
            _ => eyre::bail!("expected auto, http, grpc, grpc-tls or grpc-bidi"),
        }
    }
}

impl GcsTransportMode {
    pub(crate) fn route(self) -> GcsRoute {
        match self {
            Self::Auto | Self::Http => GcsRoute::Http,
            Self::Grpc | Self::GrpcTls | Self::GrpcBidi => GcsRoute::GrpcTls,
        }
    }

    pub(crate) fn grpc(self) -> bool {
        self.route() == GcsRoute::GrpcTls
    }

    pub(crate) fn require_http(self) -> eyre::Result<()> {
        eyre::ensure!(
            !self.grpc(),
            "GCS multipart administration requires --gcs-transport http"
        );
        Ok(())
    }

    pub(crate) fn supported(self) -> eyre::Result<()> {
        if self.grpc() && !cfg!(feature = "gcs-grpc") {
            eyre::bail!(
                "GCS gRPC support is unavailable in this build, use --gcs-transport http or build with --features gcs-grpc"
            );
        }
        Ok(())
    }
}

/// An S3 multipart administration request for Cloud Storage
#[derive(Debug)]
pub struct UnsupportedGcsWrite;

impl std::fmt::Display for UnsupportedGcsWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("multipart upload administration requires an s3:// target")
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
