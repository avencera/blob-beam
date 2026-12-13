//! Pinned server streams and bounded reassembly for bidirectional reads

use bytes::Bytes;
use eyre::eyre;
use tonic::{Code, Status};
use tonic_prost::ProstCodec;

use super::pool::{Lane, PAYLOAD};
use super::wire::status::{BidiReadObjectError, BidiReadObjectRedirectedError};
use super::wire::storage::{
    BidiReadObjectRequest, BidiReadObjectResponse, BidiReadObjectSpec, ChecksummedData,
    ContentRange, Object, ReadObjectRequest, ReadObjectResponse, ReadRange,
};
use super::{Client, bucket_name, detail, failure, params, path, request, transient};
use crate::checksum::Crc32c;
use crate::gcs::{GcsSelection, GcsSnapshot, GcsTransportMode};
use crate::retry::AttemptError;
use crate::source::BearerToken;
use crate::types::ByteRange;

// a single invalid range invalidates the snapshot, regardless of reply order
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum ReadAction {
    Retry,
    Refresh,
    Fail,
    Invalidate,
}

fn action(code: Code) -> ReadAction {
    match code {
        Code::NotFound | Code::FailedPrecondition | Code::OutOfRange | Code::DataLoss => {
            ReadAction::Invalidate
        }
        Code::Unauthenticated => ReadAction::Refresh,
        c if transient(c) => ReadAction::Retry,
        _ => ReadAction::Fail,
    }
}

pub(crate) enum ReadError {
    Invalid(eyre::Report),
    Status(Status),
    DirectUnavailable(Code),
    Local(AttemptError),
}

impl ReadError {
    pub(crate) fn invalidates_snapshot(&self) -> bool {
        match self {
            Self::Invalid(_) => true,
            Self::Status(status) => action(status.code()) == ReadAction::Invalidate,
            Self::Local(_) | Self::DirectUnavailable(_) => false,
        }
    }
}

impl From<AttemptError> for ReadError {
    fn from(error: AttemptError) -> Self {
        Self::Local(error)
    }
}

impl From<ReadError> for AttemptError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Invalid(e) => Self::Fatal(e),
            ReadError::Status(s) => failure(s.code()),
            ReadError::DirectUnavailable(code) => failure(code),
            ReadError::Local(e) => e,
        }
    }
}

fn invalid(reason: &'static str) -> ReadError {
    ReadError::Invalid(eyre!(reason))
}

fn payload(data: Option<ChecksummedData>) -> Result<Bytes, ReadError> {
    let Some(data) = data else {
        return Ok(Bytes::new());
    };
    if data.content.len() > PAYLOAD
        || data
            .crc32c
            .is_some_and(|crc| crc != Crc32c::of(&data.content).value())
    {
        return Err(invalid("invalid GCS data length or CRC32C"));
    }
    Ok(data.content)
}

struct Read<'a> {
    snapshot: &'a GcsSnapshot,
    generation: i64,
    guard: Option<i64>,
}

impl Read<'_> {
    fn check(&self, metadata: Object) -> Result<(), ReadError> {
        let s = self.snapshot;
        let info = metadata
            .info(s.identity(), Some(s.generation()))
            .map_err(ReadError::Invalid)?;
        if info.size != s.stored_size() || info.crc32c.is_some_and(|c| c != s.crc32c()) {
            return Err(invalid("GCS read metadata changed"));
        }
        Ok(())
    }

    fn spec(&self) -> BidiReadObjectSpec {
        BidiReadObjectSpec {
            bucket: bucket_name(&self.snapshot.identity.bucket),
            object: self.snapshot.identity.object.to_string(),
            generation: self.generation,
            if_generation_match: self.guard,
            ..Default::default()
        }
    }
}

pub(crate) enum Sink<'a, 'b> {
    Memory(&'a mut Vec<u8>),
    File(
        &'a mut crate::writer::ChunkWriter<'b>,
        &'a (dyn Fn(usize) + Sync),
    ),
    /// Each message's bytes, in order, for a download into a caller's sink
    Bytes(&'a mut dyn crate::engine::sink::BytesOut),
}
impl Sink<'_, '_> {
    async fn push(&mut self, bytes: Bytes) -> std::io::Result<()> {
        match self {
            Self::Memory(buf) => buf.extend_from_slice(&bytes),
            Self::File(writer, count) => {
                count(bytes.len());
                writer.push(&bytes).await?;
            }
            Self::Bytes(out) => out.push(bytes).await?,
        }
        Ok(())
    }
}
impl Client {
    pub(crate) async fn read(
        &self,
        mode: GcsTransportMode,
        snapshot: &GcsSnapshot,
        selection: &GcsSelection,
        range: ByteRange,
        mut sink: Sink<'_, '_>,
    ) -> Result<(), ReadError> {
        let generation = snapshot.generation.get() as i64;
        let (generation, guard) = match selection {
            GcsSelection::Pinned(_) => (generation, None),
            _ => (0, Some(generation)),
        };
        let read = Read {
            snapshot,
            generation,
            guard,
        };
        let mut token = self.token().await?;
        let mut refreshed = false;
        let mut next = range.start();
        let mut spec = read.spec();
        let mut client = self.clone();
        while next <= range.end() {
            let result = if mode == GcsTransportMode::GrpcBidi {
                let len = (range.end() + 1 - next).min(PAYLOAD as u64);
                match self.bidi(&read, &mut spec, next, len, token.as_ref()).await {
                    Ok(bytes) => {
                        sink.push(bytes).await.map_err(AttemptError::from)?;
                        next += len;
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            } else {
                client
                    .sequential(&read, &mut next, range.end() + 1, token.as_ref(), &mut sink)
                    .await
            };
            match result {
                Err(ReadError::DirectUnavailable(_))
                    if !self.pool.strict && next <= range.end() =>
                {
                    client.direct = None;
                }
                Err(ReadError::DirectUnavailable(Code::Unauthenticated)) => {
                    return Err(AttemptError::transient(
                        "GCS DirectPath read trailers refused authentication",
                    )
                    .into());
                }
                Err(ReadError::Status(s)) if s.code() == Code::Unauthenticated && !refreshed => {
                    token = self.refresh(token.as_ref()).await?;
                    refreshed = true;
                    if next > range.end() {
                        return Err(AttemptError::transient(
                            "GCS read trailers refused authentication",
                        )
                        .into());
                    }
                }
                Err(e) => return Err(e),
                Ok(()) => {}
            }
        }
        Ok(())
    }

    async fn sequential(
        &self,
        read: &Read<'_>,
        next: &mut u64,
        end: u64,
        token: Option<&BearerToken>,
        sink: &mut Sink<'_, '_>,
    ) -> Result<(), ReadError> {
        let s = read.snapshot;
        let req = ReadObjectRequest {
            bucket: bucket_name(&s.identity.bucket),
            object: s.identity.object.to_string(),
            generation: read.generation,
            if_generation_match: read.guard,
            read_offset: *next as i64,
            read_limit: (end - *next) as i64,
        };
        let expected = ContentRange {
            start: *next as i64,
            end: end as i64,
            complete_length: s.stored_size as i64,
        };
        let routes = params(&s.identity.bucket, false, None);
        let mut call = self
            .acquire(Lane::Data, &s.identity.bucket, "ReadObject", &routes)
            .await?;
        let req = request(req, &routes, token);
        self.ready(&mut call.grpc).await?;
        call.start(false);
        let failed = |status: Status| {
            if call.backend.is_some() {
                log::debug!(target:"blob_beam::directpath","read {}",status.code() as i32);
            }
            if let Some(backend) = &call.backend
                && (transient(status.code()) || status.code() == Code::Unauthenticated)
            {
                backend.failed(status.code());
                return ReadError::DirectUnavailable(status.code());
            }
            ReadError::Status(status)
        };
        let mut stream = self
            .timed(call.grpc.server_streaming(
                req,
                path("ReadObject"),
                ProstCodec::<_, ReadObjectResponse>::default(),
            ))
            .await
            .map_err(failed)?
            .into_inner();
        let mut first = true;
        while let Some(reply) = self.timed(stream.message()).await.map_err(failed)? {
            if let Some(data) = &reply.checksummed_data {
                self.pool
                    .metrics
                    .read(call.route(), data.content.len() as u64)
            }
            if first && (reply.content_range != Some(expected) || reply.metadata.is_none()) {
                return Err(invalid("missing or incorrect GCS read range or metadata"));
            }
            if !first && (reply.content_range.is_some() || reply.metadata.is_some()) {
                return Err(invalid("duplicate GCS read metadata"));
            }
            first = false;
            if let Some(metadata) = reply.metadata {
                read.check(metadata)?;
            }
            if reply
                .object_checksums
                .and_then(|o| o.crc32c)
                .is_some_and(|c| c != s.crc32c.value())
            {
                return Err(invalid("GCS object CRC32C changed"));
            }
            let data = payload(reply.checksummed_data)?;
            let len = data.len() as u64;
            if len > end - *next {
                return Err(invalid("GCS sent extra data"));
            }
            if len > 0 {
                sink.push(data).await.map_err(AttemptError::from)?;
                *next += len;
            }
        }
        if let Ok(Some(metadata)) = stream.trailers().await {
            call.report(&metadata)
        }
        if *next != end {
            return Err(AttemptError::transient("short GCS read").into());
        }
        Ok(())
    }

    async fn bidi(
        &self,
        read: &Read<'_>,
        spec: &mut BidiReadObjectSpec,
        start: u64,
        len: u64,
        token: Option<&BearerToken>,
    ) -> Result<Bytes, ReadError> {
        let mut batch = Batch::new(start, len);
        for redirect in 0..=3 {
            let routes = params(
                &read.snapshot.identity.bucket,
                true,
                spec.routing_token.as_deref(),
            );
            let req = BidiReadObjectRequest {
                read_object_spec: Some(spec.clone()),
                read_ranges: batch.pending(),
            };
            let need_metadata = spec.read_handle.is_none();
            let result = async {
                let mut call = self
                    .acquire(
                        Lane::Data,
                        &read.snapshot.identity.bucket,
                        "BidiReadObject",
                        &routes,
                    )
                    .await?;
                self.ready(&mut call.grpc).await?;
                call.start(false);
                let mut stream = self
                    .timed(call.grpc.streaming(
                        request(tokio_stream::once(req), &routes, token),
                        path("BidiReadObject"),
                        ProstCodec::<_, BidiReadObjectResponse>::default(),
                    ))
                    .await
                    .map_err(ReadError::Status)?
                    .into_inner();
                let mut first = true;
                while let Some(reply) = self
                    .timed(stream.message())
                    .await
                    .map_err(ReadError::Status)?
                {
                    if first && need_metadata && reply.metadata.is_none() {
                        return Err(invalid("missing GCS read metadata"));
                    }
                    first = false;
                    if let Some(metadata) = reply.metadata {
                        read.check(metadata)?;
                    }
                    if let Some(handle) = reply.read_handle {
                        spec.read_handle = Some(handle);
                    }
                    for data in reply.object_data_ranges {
                        if let Some(chunk) = &data.checksummed_data {
                            self.pool
                                .metrics
                                .read(call.route(), chunk.content.len() as u64)
                        }
                        batch.push(data)?;
                    }
                }
                Ok(())
            }
            .await;
            match result {
                Ok(()) if batch.pending().is_empty() => return Ok(batch.data.into()),
                Ok(()) => return Err(invalid("unfinished GCS read range")),
                Err(ReadError::Status(s)) => {
                    if let Some(errors) =
                        detail::<BidiReadObjectError>(&s, "google.storage.v2.BidiReadObjectError")
                    {
                        let mut code = None;
                        for error in errors.read_range_errors {
                            if !batch.pending().iter().any(|r| r.read_id == error.read_id) {
                                return Err(invalid("unknown GCS read error ID"));
                            }
                            let status = error
                                .status
                                .ok_or_else(|| invalid("missing GCS read error status"))?;
                            let next = Code::from_i32(status.code);
                            if next == Code::Ok {
                                return Err(invalid("invalid GCS read error status"));
                            }
                            if code.is_none_or(|current| action(next) > action(current)) {
                                code = Some(next);
                            }
                        }
                        if let Some(code) = code {
                            return Err(ReadError::Status(Status::new(code, "")));
                        }
                    }
                    if s.code() != Code::Aborted || redirect == 3 || batch.pending().is_empty() {
                        return Err(ReadError::Status(s));
                    }
                    let Some(redirect) = detail::<BidiReadObjectRedirectedError>(
                        &s,
                        "google.storage.v2.BidiReadObjectRedirectedError",
                    ) else {
                        return Err(ReadError::Status(s));
                    };
                    spec.routing_token = Some(
                        redirect
                            .routing_token
                            .filter(|t| !t.is_empty())
                            .ok_or_else(|| invalid("missing GCS routing token"))?,
                    );
                    if redirect.read_handle.is_some() {
                        spec.read_handle = redirect.read_handle;
                    }
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
}

// at most eight independent subranges share one bounded reorder buffer
struct Batch {
    start: i64,
    data: Vec<u8>,
    ranges: Vec<Option<ReadRange>>,
}

impl Batch {
    fn new(start: u64, len: u64) -> Self {
        let width = len.div_ceil(8);
        let ranges = (0..len)
            .step_by(width as usize)
            .enumerate()
            .map(|(i, offset)| {
                Some(ReadRange {
                    read_id: i as i64 + 1,
                    read_offset: (start + offset) as i64,
                    read_length: width.min(len - offset) as i64,
                })
            })
            .collect();
        Self {
            start: start as i64,
            data: vec![0; len as usize],
            ranges,
        }
    }

    fn pending(&self) -> Vec<ReadRange> {
        self.ranges.iter().flatten().copied().collect()
    }

    fn push(&mut self, reply: super::wire::storage::ObjectRangeData) -> Result<(), ReadError> {
        let r = reply
            .read_range
            .ok_or_else(|| invalid("missing GCS read range"))?;
        let slot = self
            .ranges
            .iter_mut()
            .find(|v| v.is_some_and(|p| p.read_id == r.read_id))
            .ok_or_else(|| invalid("unknown or completed GCS read ID"))?;
        let expected = slot.as_mut().expect("active range");
        let data = payload(reply.checksummed_data)?;
        let n = data.len() as i64;
        if r.read_offset != expected.read_offset
            || r.read_length != n
            || n > expected.read_length
            || reply.range_end != (n == expected.read_length)
        {
            return Err(invalid("invalid GCS range offset, length or end"));
        }
        let offset = (r.read_offset - self.start) as usize;
        self.data[offset..offset + data.len()].copy_from_slice(&data);
        expected.read_offset += n;
        expected.read_length -= n;
        if reply.range_end {
            *slot = None;
        }
        Ok(())
    }
}
