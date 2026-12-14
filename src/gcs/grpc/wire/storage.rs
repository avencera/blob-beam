//! Storage v2 subset from googleapis b958589

use bytes::Bytes;
use prost::{Message, Oneof};
use std::collections::BTreeMap;

#[derive(Clone, Message)]
pub struct Object {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub bucket: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
    #[prost(int64, tag = "6")]
    pub size: i64,
    #[prost(string, tag = "7")]
    pub content_encoding: String,
    #[prost(string, tag = "8")]
    pub content_disposition: String,
    #[prost(string, tag = "9")]
    pub cache_control: String,
    #[prost(string, tag = "11")]
    pub content_language: String,
    #[prost(string, tag = "13")]
    pub content_type: String,
    #[prost(message, optional, tag = "16")]
    pub checksums: Option<ObjectChecksums>,
    #[prost(btree_map = "string, string", tag = "22")]
    pub metadata: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Message)]
pub struct ObjectChecksums {
    #[prost(fixed32, optional, tag = "1")]
    pub crc32c: Option<u32>,
}

#[derive(Clone, Message)]
pub struct ChecksummedData {
    #[prost(bytes = "bytes", tag = "1")]
    pub content: Bytes,
    #[prost(fixed32, optional, tag = "2")]
    pub crc32c: Option<u32>,
}

#[derive(Clone, Message)]
pub struct GetObjectRequest {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
    #[prost(int64, optional, tag = "4")]
    pub if_generation_match: Option<i64>,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct ListObjectsRequest {
    #[prost(string, tag = "1")]
    pub parent: String,
    #[prost(int32, tag = "2")]
    pub page_size: i32,
    #[prost(string, tag = "3")]
    pub page_token: String,
    #[prost(string, tag = "6")]
    pub prefix: String,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct ListObjectsResponse {
    #[prost(message, repeated, tag = "1")]
    pub objects: Vec<Object>,
    #[prost(string, tag = "3")]
    pub next_page_token: String,
}

#[derive(Clone, Message)]
pub struct TestIamPermissionsRequest {
    #[prost(string, tag = "1")]
    pub resource: String,
    #[prost(string, repeated, tag = "2")]
    pub permissions: Vec<String>,
}

#[derive(Clone, Message)]
pub struct TestIamPermissionsResponse {
    #[prost(string, repeated, tag = "1")]
    pub permissions: Vec<String>,
}

#[derive(Clone, Message)]
pub struct GetBucketRequest {
    #[prost(string, tag = "1")]
    pub name: String,
}

#[derive(Clone, Message)]
pub struct Bucket {
    #[prost(string, tag = "5")]
    pub location: String,
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "7")]
    pub storage_class: String,
    #[prost(bool, tag = "14")]
    pub default_event_based_hold: bool,
    #[prost(message, optional, tag = "17")]
    pub versioning: Option<Switch>,
    #[prost(message, optional, tag = "20")]
    pub encryption: Option<()>,
    #[prost(message, optional, tag = "22")]
    pub retention_policy: Option<()>,
    #[prost(message, optional, tag = "28")]
    pub autoclass: Option<Switch>,
    #[prost(message, optional, tag = "31")]
    pub soft_delete_policy: Option<SoftDeletePolicy>,
    #[prost(message, optional, tag = "32")]
    pub hierarchical_namespace: Option<Switch>,
    #[prost(message, optional, tag = "33")]
    pub object_retention: Option<Switch>,
}

#[derive(Clone, Copy, Message)]
pub struct Switch {
    #[prost(bool, tag = "1")]
    pub enabled: bool,
}

#[derive(Clone, Copy, Message)]
pub struct SoftDeletePolicy {
    #[prost(message, optional, tag = "1")]
    pub retention_duration: Option<prost_types::Duration>,
}

#[derive(Clone, Message)]
pub struct DeleteObjectRequest {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "4")]
    pub generation: i64,
    #[prost(int64, optional, tag = "5")]
    pub if_generation_match: Option<i64>,
}

#[derive(Clone, Message)]
pub struct ReadObjectRequest {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
    #[prost(int64, tag = "4")]
    pub read_offset: i64,
    #[prost(int64, tag = "5")]
    pub read_limit: i64,
    #[prost(int64, optional, tag = "6")]
    pub if_generation_match: Option<i64>,
}

#[derive(Clone, Message)]
pub struct ReadObjectResponse {
    #[prost(message, optional, tag = "1")]
    pub checksummed_data: Option<ChecksummedData>,
    #[prost(message, optional, tag = "2")]
    pub object_checksums: Option<ObjectChecksums>,
    #[prost(message, optional, tag = "3")]
    pub content_range: Option<ContentRange>,
    #[prost(message, optional, tag = "4")]
    pub metadata: Option<Object>,
}

#[derive(Clone, Copy, Message, PartialEq)]
pub struct ContentRange {
    #[prost(int64, tag = "1")]
    pub start: i64,
    #[prost(int64, tag = "2")]
    pub end: i64,
    #[prost(int64, tag = "3")]
    pub complete_length: i64,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiReadObjectSpec {
    #[prost(string, tag = "1")]
    pub bucket: String,
    #[prost(string, tag = "2")]
    pub object: String,
    #[prost(int64, tag = "3")]
    pub generation: i64,
    #[prost(int64, optional, tag = "4")]
    pub if_generation_match: Option<i64>,
    #[prost(message, optional, tag = "13")]
    pub read_handle: Option<Handle>,
    #[prost(string, optional, tag = "14")]
    pub routing_token: Option<String>,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct Handle {
    #[prost(bytes = "bytes", tag = "1")]
    pub handle: Bytes,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiReadObjectRequest {
    #[prost(message, optional, tag = "1")]
    pub read_object_spec: Option<BidiReadObjectSpec>,
    #[prost(message, repeated, tag = "8")]
    pub read_ranges: Vec<ReadRange>,
}

#[derive(Clone, Copy, Message)]
pub struct ReadRange {
    #[prost(int64, tag = "1")]
    pub read_offset: i64,
    #[prost(int64, tag = "2")]
    pub read_length: i64,
    #[prost(int64, tag = "3")]
    pub read_id: i64,
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiReadObjectResponse {
    #[prost(message, optional, tag = "4")]
    pub metadata: Option<Object>,
    #[prost(message, repeated, tag = "6")]
    pub object_data_ranges: Vec<ObjectRangeData>,
    #[prost(message, optional, tag = "7")]
    pub read_handle: Option<Handle>,
}

#[derive(Clone, Message)]
pub struct ObjectRangeData {
    #[prost(message, optional, tag = "1")]
    pub checksummed_data: Option<ChecksummedData>,
    #[prost(message, optional, tag = "2")]
    pub read_range: Option<ReadRange>,
    #[prost(bool, tag = "3")]
    pub range_end: bool,
}

#[derive(Clone, Message)]
pub struct WriteObjectSpec {
    #[prost(message, optional, tag = "1")]
    pub resource: Option<Object>,
    #[prost(int64, optional, tag = "3")]
    pub if_generation_match: Option<i64>,
    #[prost(int64, optional, tag = "8")]
    pub object_size: Option<i64>,
    #[prost(bool, optional, tag = "9")]
    pub appendable: Option<bool>,
}

#[derive(Clone, Message)]
pub struct StartResumableWriteRequest {
    #[prost(message, optional, tag = "1")]
    pub write_object_spec: Option<WriteObjectSpec>,
}

// StartResumableWriteResponse, QueryWriteStatusRequest and CancelResumableWriteRequest
#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct UploadId {
    #[prost(string, tag = "1")]
    pub upload_id: String,
}

#[derive(Clone, Oneof)]
#[prost(skip_debug)]
pub enum FirstMessage {
    #[prost(string, tag = "1")]
    UploadId(String),
    #[prost(message, tag = "2")]
    Spec(Box<WriteObjectSpec>),
}

#[derive(Clone, Message)]
#[prost(skip_debug)]
pub struct BidiWriteObjectRequest {
    #[prost(oneof = "FirstMessage", tags = "1, 2")]
    pub first_message: Option<FirstMessage>,
    #[prost(int64, tag = "3")]
    pub write_offset: i64,
    #[prost(message, optional, tag = "4")]
    pub checksummed_data: Option<ChecksummedData>,
    #[prost(message, optional, tag = "6")]
    pub object_checksums: Option<ObjectChecksums>,
    #[prost(bool, tag = "7")]
    pub state_lookup: bool,
    #[prost(bool, tag = "8")]
    pub flush: bool,
    #[prost(bool, tag = "9")]
    pub finish_write: bool,
}

#[derive(Clone, Oneof)]
pub enum WriteStatus {
    #[prost(int64, tag = "1")]
    PersistedSize(i64),
    #[prost(message, tag = "2")]
    Resource(Box<Object>),
}

// both QueryWriteStatusResponse and BidiWriteObjectResponse use this oneof
#[derive(Clone, Message)]
pub struct WriteResponse {
    #[prost(oneof = "WriteStatus", tags = "1, 2")]
    pub write_status: Option<WriteStatus>,
}

#[derive(Clone, Message)]
pub struct ComposeObjectRequest {
    #[prost(message, optional, tag = "1")]
    pub destination: Option<Object>,
    #[prost(message, repeated, tag = "2")]
    pub source_objects: Vec<SourceObject>,
    #[prost(int64, optional, tag = "4")]
    pub if_generation_match: Option<i64>,
    #[prost(message, optional, tag = "10")]
    pub object_checksums: Option<ObjectChecksums>,
    #[prost(bool, optional, tag = "11")]
    pub delete_source_objects: Option<bool>,
}

#[derive(Clone, Message)]
pub struct SourceObject {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(int64, tag = "2")]
    pub generation: i64,
    #[prost(message, optional, tag = "3")]
    pub object_preconditions: Option<ObjectPreconditions>,
}

#[derive(Clone, Copy, Message)]
pub struct ObjectPreconditions {
    #[prost(int64, optional, tag = "1")]
    pub if_generation_match: Option<i64>,
}
