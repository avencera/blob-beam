//! Rich error details, with server messages deliberately omitted

use super::storage::Handle;
use prost::Message;
use prost_types::Any;

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct Status {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<Any>,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiReadObjectRedirectedError {
    #[prost(message, optional, tag = "1")]
    pub read_handle: Option<Handle>,
    #[prost(string, optional, tag = "2")]
    pub routing_token: Option<String>,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiWriteObjectRedirectedError {
    #[prost(string, optional, tag = "1")]
    pub routing_token: Option<String>,
    #[prost(message, optional, tag = "2")]
    pub write_handle: Option<Handle>,
    #[prost(int64, optional, tag = "3")]
    pub generation: Option<i64>,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiReadObjectError {
    #[prost(message, repeated, tag = "1")]
    pub read_range_errors: Vec<ReadRangeError>,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct ReadRangeError {
    #[prost(int64, tag = "1")]
    pub read_id: i64,
    #[prost(message, optional, tag = "2")]
    pub status: Option<Status>,
}

#[derive(Clone, Message)]
pub struct ErrorInfo {
    #[prost(string, tag = "1")]
    pub reason: String,
}
