//! Lowercase hex encoding and SHA-256 hex digest helpers.

use sha2::{Digest, Sha256};

const HEX: &[u8; 16] = b"0123456789abcdef";

/// Encode `bytes` as lowercase hexadecimal.
pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    // SAFETY: `HEX` contains only ASCII bytes.
    unsafe { String::from_utf8_unchecked(out) }
}

/// Lowercase hex SHA-256 digest of `bytes` (64 characters).
pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex_encode(&Sha256::digest(bytes.as_ref()))
}

/// First `len` hex characters of the lowercase SHA-256 digest of `bytes`.
pub fn sha256_hex_prefix(bytes: impl AsRef<[u8]>, len: usize) -> String {
    let mut out = sha256_hex(bytes);
    out.truncate(len);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_and_encodes_hex() {
        assert_eq!(hex_encode(&[0x00, 0xab, 0xff]), "00abff");
        assert_eq!(
            sha256_hex("hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(sha256_hex_prefix("hello", 16), "2cf24dba5fb0a30e");
    }
}
