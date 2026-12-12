//! Client subset of grpc.gcp handshaker and transport_security_common at grpc-go f3c26c55

use prost::{Message, Oneof};
use zeroize::Zeroize;

#[derive(Message)]
#[prost(skip_debug)]
pub struct HandshakerReq {
    #[prost(oneof = "Request", tags = "1, 3")]
    pub req: Option<Request>,
}

#[derive(Oneof)]
#[prost(skip_debug)]
pub enum Request {
    #[prost(message, tag = "1")]
    ClientStart(StartClientHandshakeReq),
    #[prost(message, tag = "3")]
    Next(NextHandshakeMessageReq),
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct StartClientHandshakeReq {
    #[prost(int32, tag = "1")]
    pub handshake_security_protocol: i32,
    #[prost(string, repeated, tag = "2")]
    pub application_protocols: Vec<String>,
    #[prost(string, repeated, tag = "3")]
    pub record_protocols: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    pub target_identities: Vec<Identity>,
    #[prost(string, tag = "8")]
    pub target_name: String,
    #[prost(message, optional, tag = "9")]
    pub rpc_versions: Option<RpcProtocolVersions>,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct NextHandshakeMessageReq {
    #[prost(bytes, tag = "1")]
    pub in_bytes: Vec<u8>,
    #[prost(uint32, tag = "2")]
    pub network_latency_ms: u32,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct Identity {
    #[prost(oneof = "Name", tags = "1, 2")]
    pub identity_oneof: Option<Name>,
}

#[derive(Oneof, PartialEq)]
#[prost(skip_debug)]
pub enum Name {
    #[prost(string, tag = "1")]
    ServiceAccount(String),
    #[prost(string, tag = "2")]
    Hostname(String),
}

#[derive(Clone, Copy, Message)]
pub struct RpcProtocolVersions {
    #[prost(message, optional, tag = "1")]
    pub max_rpc_version: Option<Version>,
    #[prost(message, optional, tag = "2")]
    pub min_rpc_version: Option<Version>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Message)]
pub struct Version {
    #[prost(uint32, tag = "1")]
    pub major: u32,
    #[prost(uint32, tag = "2")]
    pub minor: u32,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct HandshakerResp {
    #[prost(bytes, tag = "1")]
    pub out_frames: Vec<u8>,
    #[prost(uint32, tag = "2")]
    pub bytes_consumed: u32,
    #[prost(message, optional, tag = "3")]
    pub result: Option<HandshakerResult>,
    #[prost(message, optional, tag = "4")]
    pub status: Option<HandshakerStatus>,
}

#[derive(Message)]
#[prost(skip_debug)]
pub struct HandshakerResult {
    #[prost(string, tag = "1")]
    pub application_protocol: String,
    #[prost(string, tag = "2")]
    pub record_protocol: String,
    #[prost(bytes, tag = "3")]
    pub key_data: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    pub peer_identity: Option<Identity>,
    #[prost(message, optional, tag = "7")]
    pub peer_rpc_versions: Option<RpcProtocolVersions>,
    #[prost(uint32, tag = "8")]
    pub max_frame_size: u32,
}

impl Drop for HandshakerResult {
    fn drop(&mut self) {
        self.key_data.zeroize();
    }
}

#[derive(Message)]
pub struct HandshakerStatus {
    #[prost(uint32, tag = "1")]
    pub code: u32,
}
