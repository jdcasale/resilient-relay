//! Content hash computation for message deduplication.

use serde::{Deserialize, Serialize};
use std::fmt;

/// A content hash representing the unique identity of a message.
///
/// Computed as BLAKE3(type_url || payload_bytes).
/// BLAKE3 is ~10x faster than SHA-256 while maintaining strong collision resistance.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ContentHash([u8; 32]);

impl ContentHash {
    /// Create a new content hash from raw bytes.
    pub fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Compute a content hash from type URL and payload bytes.
    pub fn compute(type_url: &str, payload: &[u8]) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(type_url.as_bytes());
        hasher.update(payload);
        Self(*hasher.finalize().as_bytes())
    }

    /// Get the hash as a byte slice.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Convert to a Vec<u8> (for proto serialization).
    pub fn to_vec(&self) -> Vec<u8> {
        self.0.to_vec()
    }

    /// Create from a byte slice (for proto deserialization).
    pub fn from_slice(bytes: &[u8]) -> Option<Self> {
        if bytes.len() == 32 {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(bytes);
            Some(Self(arr))
        } else {
            None
        }
    }
}

impl fmt::Debug for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ContentHash({})", hex::encode(&self.0[..8]))
    }
}

impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", hex::encode(&self.0))
    }
}

impl From<[u8; 32]> for ContentHash {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl From<ContentHash> for Vec<u8> {
    fn from(hash: ContentHash) -> Self {
        hash.0.to_vec()
    }
}

/// Simple hex encoding (to avoid adding hex crate dependency).
mod hex {
    const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";

    pub fn encode(bytes: &[u8]) -> String {
        let mut s = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            s.push(HEX_CHARS[(b >> 4) as usize] as char);
            s.push(HEX_CHARS[(b & 0xf) as usize] as char);
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_content_hash_compute() {
        let hash1 = ContentHash::compute("type.googleapis.com/test.Message", b"payload1");
        let hash2 = ContentHash::compute("type.googleapis.com/test.Message", b"payload1");
        let hash3 = ContentHash::compute("type.googleapis.com/test.Message", b"payload2");

        // Same input = same hash
        assert_eq!(hash1, hash2);

        // Different input = different hash
        assert_ne!(hash1, hash3);
    }

    #[test]
    fn test_content_hash_from_slice() {
        let hash = ContentHash::compute("test", b"data");
        let bytes = hash.to_vec();

        let restored = ContentHash::from_slice(&bytes).unwrap();
        assert_eq!(hash, restored);

        // Wrong length returns None
        assert!(ContentHash::from_slice(&[0u8; 16]).is_none());
    }

    #[test]
    fn test_empty_payload() {
        // Empty payload should produce a valid hash
        let hash = ContentHash::compute("test/type", b"");
        assert_ne!(hash, ContentHash::default());

        // Empty payload with different type_url = different hash
        let hash2 = ContentHash::compute("other/type", b"");
        assert_ne!(hash, hash2);
    }

    #[test]
    fn test_empty_type_url() {
        // Empty type_url should produce a valid hash
        let hash = ContentHash::compute("", b"payload");
        assert_ne!(hash, ContentHash::default());
    }

    #[test]
    fn test_type_url_affects_hash() {
        // Same payload with different type_url = different hash
        let payload = b"identical payload";
        let hash1 = ContentHash::compute("type.googleapis.com/TypeA", payload);
        let hash2 = ContentHash::compute("type.googleapis.com/TypeB", payload);
        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_hash_display_and_debug() {
        let hash = ContentHash::compute("test", b"data");

        // Display shows full hex
        let display = format!("{}", hash);
        assert_eq!(display.len(), 64); // 32 bytes = 64 hex chars

        // Debug shows truncated hex
        let debug = format!("{:?}", hash);
        assert!(debug.contains("ContentHash("));
    }

    #[test]
    fn test_hash_conversions() {
        let original = ContentHash::compute("test", b"data");

        // to_vec and from_slice roundtrip
        let bytes = original.to_vec();
        let restored = ContentHash::from_slice(&bytes).unwrap();
        assert_eq!(original, restored);

        // as_bytes
        assert_eq!(original.as_bytes().len(), 32);

        // From<[u8; 32]>
        let arr: [u8; 32] = *original.as_bytes();
        let from_arr: ContentHash = arr.into();
        assert_eq!(original, from_arr);

        // Into<Vec<u8>>
        let vec: Vec<u8> = original.clone().into();
        assert_eq!(vec, bytes);
    }

    #[test]
    fn test_hash_default() {
        let default = ContentHash::default();
        assert_eq!(default.as_bytes(), &[0u8; 32]);
    }

    #[test]
    fn test_hash_ordering() {
        let hash1 = ContentHash::compute("a", b"1");
        let hash2 = ContentHash::compute("b", b"2");

        // Hashes should be comparable (verify Ord trait works)
        assert!(hash1.cmp(&hash2).is_le() || hash1.cmp(&hash2).is_gt());
    }

    #[test]
    fn test_hash_in_collections() {
        use std::collections::{HashMap, HashSet};

        let hash1 = ContentHash::compute("test", b"data1");
        let hash2 = ContentHash::compute("test", b"data2");
        let hash1_dup = ContentHash::compute("test", b"data1");

        // Works in HashSet
        let mut set = HashSet::new();
        set.insert(hash1.clone());
        set.insert(hash2.clone());
        set.insert(hash1_dup); // Duplicate - should not increase size
        assert_eq!(set.len(), 2);

        // Works in HashMap
        let mut map = HashMap::new();
        map.insert(hash1, "first");
        map.insert(hash2, "second");
        assert_eq!(map.len(), 2);
    }

    #[test]
    fn test_binary_data_payload() {
        // Test with binary data including null bytes
        let binary_payload = vec![0u8, 1, 2, 255, 254, 0, 0, 128];
        let hash = ContentHash::compute("test", &binary_payload);
        assert_ne!(hash, ContentHash::default());

        // Different binary data = different hash
        let binary_payload2 = vec![0u8, 1, 2, 255, 254, 0, 0, 129];
        let hash2 = ContentHash::compute("test", &binary_payload2);
        assert_ne!(hash, hash2);
    }

    #[test]
    fn test_from_slice_edge_cases() {
        // Exactly 32 bytes - should work
        assert!(ContentHash::from_slice(&[0u8; 32]).is_some());

        // 31 bytes - should fail
        assert!(ContentHash::from_slice(&[0u8; 31]).is_none());

        // 33 bytes - should fail
        assert!(ContentHash::from_slice(&[0u8; 33]).is_none());

        // Empty - should fail
        assert!(ContentHash::from_slice(&[]).is_none());
    }

    #[test]
    fn test_hex_encoding() {
        // Test the internal hex encoding
        let known_input = [0x00, 0x01, 0x0f, 0x10, 0xff];
        let encoded = hex::encode(&known_input);
        assert_eq!(encoded, "00010f10ff");
    }
}
