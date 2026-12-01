//! A test-side CRC-64/NVME, table-driven from the catalogue parameters and sharing no code with
//! the library's SIMD path, so the mock S3 checks what clients send independently

use std::sync::OnceLock;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

/// The reflected CRC-64/NVME polynomial (`0xad93d23594c93659` bit-reversed)
const POLY: u64 = 0x9a6c_9329_ac4b_c9b5;

fn table() -> &'static [u64; 256] {
    static TABLE: OnceLock<[u64; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table = [0u64; 256];
        for (index, entry) in table.iter_mut().enumerate() {
            let mut crc = index as u64;
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ POLY
                } else {
                    crc >> 1
                };
            }
            *entry = crc;
        }
        table
    })
}

/// CRC-64/NVME of `data`
pub fn crc64nvme(data: &[u8]) -> u64 {
    let table = table();
    !data.iter().fold(u64::MAX, |crc, &byte| {
        table[((crc ^ u64::from(byte)) & 0xff) as usize] ^ (crc >> 8)
    })
}

/// The `x-amz-checksum-crc64nvme` form: base64 of the big-endian bytes
pub fn to_header(crc: u64) -> String {
    STANDARD.encode(crc.to_be_bytes())
}

/// Parses the header form back, `None` unless it is base64 of exactly 8 bytes
pub fn from_header(value: &str) -> Option<u64> {
    let bytes = STANDARD.decode(value).ok()?;
    Some(u64::from_be_bytes(bytes.try_into().ok()?))
}

#[test]
fn test_crc_matches_the_catalogue_check_value() {
    assert_eq!(crc64nvme(b"123456789"), 0xae8b_1486_0a79_9888);
    assert_eq!(to_header(0xae8b_1486_0a79_9888), "rosUhgp5mIg=");
    assert_eq!(from_header("rosUhgp5mIg="), Some(0xae8b_1486_0a79_9888));
}
