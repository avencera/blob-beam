//! grpc.lookup.v1 at grpc-go f3c26c55

use prost::Message;
use prost_types::{Any, Duration};
use std::collections::BTreeMap;

pub const PATH: &str = "/grpc.lookup.v1.RouteLookupService/RouteLookup";

#[derive(Message)]
#[prost(skip_debug)]
pub struct RouteLookupRequest {
    #[prost(string, tag = "3")]
    pub target_type: String,
    #[prost(btree_map = "string, string", tag = "4")]
    pub key_map: BTreeMap<String, String>,
    #[prost(enumeration = "Reason", tag = "5")]
    pub reason: i32,
    #[prost(string, tag = "6")]
    pub stale_header_data: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum Reason {
    Unknown = 0,
    Miss = 1,
    Stale = 2,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct RouteLookupResponse {
    #[prost(string, repeated, tag = "3")]
    pub targets: Vec<String>,
    #[prost(string, tag = "2")]
    pub header_data: String,
    #[prost(message, repeated, tag = "4")]
    pub extensions: Vec<Any>,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct RouteLookupClusterSpecifier {
    #[prost(message, optional, tag = "1")]
    pub route_lookup_config: Option<RouteLookupConfig>,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct RouteLookupConfig {
    #[prost(message, repeated, tag = "2")]
    pub grpc_keybuilders: Vec<GrpcKeyBuilder>,
    #[prost(string, tag = "3")]
    pub lookup_service: String,
    #[prost(message, optional, tag = "4")]
    pub lookup_service_timeout: Option<Duration>,
    #[prost(message, optional, tag = "5")]
    pub max_age: Option<Duration>,
    #[prost(message, optional, tag = "6")]
    pub stale_age: Option<Duration>,
    #[prost(int64, tag = "7")]
    pub cache_size_bytes: i64,
    #[prost(string, tag = "9")]
    pub default_target: String,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct GrpcKeyBuilder {
    #[prost(message, repeated, tag = "1")]
    pub names: Vec<Name>,
    #[prost(message, repeated, tag = "2")]
    pub headers: Vec<NameMatcher>,
    #[prost(message, optional, tag = "3")]
    pub extra_keys: Option<ExtraKeys>,
}

#[derive(Message)]
pub struct Name {
    #[prost(string, tag = "1")]
    pub service: String,
    #[prost(string, tag = "2")]
    pub method: String,
}

#[derive(Message)]
pub struct ExtraKeys {
    #[prost(string, tag = "1")]
    pub host: String,
    #[prost(string, tag = "2")]
    pub service: String,
    #[prost(string, tag = "3")]
    pub method: String,
}

#[derive(Message)]
pub struct NameMatcher {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, repeated, tag = "2")]
    pub names: Vec<String>,
    #[prost(bool, tag = "3")]
    pub required_match: bool,
}
