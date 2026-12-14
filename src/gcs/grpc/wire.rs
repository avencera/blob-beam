//! Checked-in, private wire types, independent of protoc

pub(crate) mod discovery;
pub(crate) mod handshaker;
pub(crate) mod lookup;
pub(crate) mod status;
pub(crate) mod storage;

#[cfg(test)]
mod tests {
    use super::status::{BidiReadObjectRedirectedError, BidiWriteObjectRedirectedError, Status};
    use super::storage::{
        BidiWriteObjectRequest, ChecksummedData, ComposeObjectRequest, FirstMessage,
        ObjectChecksums, ReadObjectRequest, WriteObjectSpec, WriteResponse, WriteStatus,
    };
    use prost::Message;

    fn golden<T: Message + Default>(bytes: &[u8]) -> T {
        let message = T::decode(bytes).unwrap();
        assert_eq!(message.encode_to_vec(), bytes);
        message
    }

    #[test]
    fn optional_zero_is_distinct_from_absent() {
        assert_eq!(golden::<WriteObjectSpec>(&[]).if_generation_match, None);
        let spec = golden::<WriteObjectSpec>(&[0x18, 0, 0x40, 0, 0x48, 0]);
        assert_eq!(
            (spec.if_generation_match, spec.object_size, spec.appendable),
            (Some(0), Some(0), Some(false))
        );
        assert_eq!(
            golden::<WriteObjectSpec>(&[0x18, 0x96, 1]).if_generation_match,
            Some(150)
        );
        assert_eq!(
            golden::<ComposeObjectRequest>(&[0x20, 0, 0x58, 1]).if_generation_match,
            Some(0)
        );
        assert!(matches!(
            golden::<WriteResponse>(&[8, 0]).write_status,
            Some(WriteStatus::PersistedSize(0))
        ));
        assert_eq!(golden::<ObjectChecksums>(&[13, 0, 0, 0, 0]).crc32c, Some(0));
        assert_eq!(
            golden::<ChecksummedData>(&[21, 0x83, 0x92, 0x06, 0xe3]).crc32c,
            Some(0xe3069283)
        );
    }

    #[test]
    fn ranges_write_offsets_and_finish() {
        let r = golden::<ReadObjectRequest>(&[10, 1, 98, 18, 1, 107, 24, 4, 32, 5, 40, 6, 48, 4]);
        assert_eq!(
            (
                r.generation,
                r.read_offset,
                r.read_limit,
                r.if_generation_match
            ),
            (4, 5, 6, Some(4))
        );
        let w = golden::<BidiWriteObjectRequest>(&[
            10, 1, 120, 24, 7, 34, 3, 10, 1, 97, 50, 5, 13, 1, 2, 3, 4, 72, 1,
        ]);
        assert!(matches!(w.first_message, Some(FirstMessage::UploadId(_))));
        assert_eq!(w.write_offset, 7);
        assert!(w.finish_write);
        assert_eq!(w.object_checksums.unwrap().crc32c, Some(0x04030201));
    }

    #[test]
    fn redirected_status_preserves_binary_handle_and_token() {
        let url = b"type.googleapis.com/google.storage.v2.BidiReadObjectRedirectedError";
        let mut bytes = vec![8, 10, 26, (url.len() + 12) as u8, 10, url.len() as u8];
        bytes.extend(url);
        bytes.extend([18, 8, 10, 3, 10, 1, 255, 18, 1, 43]);
        let status = golden::<Status>(&bytes);
        assert_eq!(status.code, 10);
        let r = golden::<BidiReadObjectRedirectedError>(&status.details[0].value);
        assert_eq!(r.routing_token.as_deref(), Some("+"));
        assert_eq!(r.read_handle.unwrap().handle.as_ref(), [255]);
        let w = golden::<BidiWriteObjectRedirectedError>(&[10, 1, 120, 18, 3, 10, 1, 9, 24, 8]);
        assert_eq!(w.generation, Some(8));
        assert_eq!(w.write_handle.unwrap().handle.as_ref(), [9]);
    }
}
