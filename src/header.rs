//! Self-describing 4-byte wire header and format/codec ID newtypes.
//!
//! Every value stored by `rediscache` is prefixed with a strict 4-byte header:
//!
//! ```text
//! +--------+---------+---------------+----------+----------------------------------+
//! | Byte 0 | Byte 1  |    Byte 2     |  Byte 3  |            Bytes 4..             |
//! +--------+---------+---------------+----------+----------------------------------+
//! |  0xC1  |  0x01   | serializer_id | codec_id | compressed(serialized(payload))  |
//! +--------+---------+---------------+----------+----------------------------------+
//! ```

use std::fmt;

use crate::error::{BuildError, HeaderError};

/// Wire identifier for a serializer (`0..=127` built-in, `128..=255` custom).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SerializerId(u8);

impl SerializerId {
    /// Unspecified / reserved serializer ID (`0`).
    pub const NONE: Self = Self(0);
    /// Built-in MessagePack serializer (`1`).
    pub const MSGPACK: Self = Self(1);
    /// Built-in JSON serializer (`2`).
    pub const JSON: Self = Self(2);
    /// Minimum ID reserved for user-defined custom serializers (`128`).
    pub const CUSTOM_MIN: u8 = 128;

    /// Create a custom serializer ID, validating that it lies in `128..=255`.
    pub fn custom(id: u8) -> Result<Self, BuildError> {
        if id >= Self::CUSTOM_MIN {
            Ok(Self(id))
        } else {
            Err(BuildError::InvalidCustomSerializerId(id))
        }
    }

    /// Construct a [`SerializerId`] directly from a raw wire byte.
    pub const fn from_raw(id: u8) -> Self {
        Self(id)
    }

    /// Return the underlying wire byte.
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this ID falls in the built-in range (`0..=127`).
    pub const fn is_builtin(self) -> bool {
        self.0 < Self::CUSTOM_MIN
    }

    /// Returns `true` if this ID falls in the custom user-defined range (`128..=255`).
    pub const fn is_custom(self) -> bool {
        self.0 >= Self::CUSTOM_MIN
    }
}

impl From<SerializerId> for u8 {
    fn from(id: SerializerId) -> Self {
        id.0
    }
}

impl fmt::Display for SerializerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Wire identifier for a compression codec (`0..=127` built-in, `128..=255` custom).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CodecId(u8);

impl CodecId {
    /// No compression / passthrough (`0`).
    pub const NONE: Self = Self(0);
    /// Raw DEFLATE (`1`).
    pub const FLATE: Self = Self(1);
    /// Gzip (`2`).
    pub const GZIP: Self = Self(2);
    /// Size-prepended LZ4 block (`3`).
    pub const LZ4: Self = Self(3);
    /// S2 block (`4`).
    pub const S2: Self = Self(4);
    /// Snappy block (`5`).
    pub const SNAPPY: Self = Self(5);
    /// Zstandard (`6`).
    pub const ZSTD: Self = Self(6);
    /// Minimum ID reserved for user-defined custom codecs (`128`).
    pub const CUSTOM_MIN: u8 = 128;

    /// Create a custom codec ID, validating that it lies in `128..=255`.
    pub fn custom(id: u8) -> Result<Self, BuildError> {
        if id >= Self::CUSTOM_MIN {
            Ok(Self(id))
        } else {
            Err(BuildError::InvalidCustomCodecId(id))
        }
    }

    /// Construct a [`CodecId`] directly from a raw wire byte.
    pub const fn from_raw(id: u8) -> Self {
        Self(id)
    }

    /// Return the underlying wire byte.
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// Returns `true` if this ID falls in the built-in range (`0..=127`).
    pub const fn is_builtin(self) -> bool {
        self.0 < Self::CUSTOM_MIN
    }

    /// Returns `true` if this ID falls in the custom user-defined range (`128..=255`).
    pub const fn is_custom(self) -> bool {
        self.0 >= Self::CUSTOM_MIN
    }
}

impl From<CodecId> for u8 {
    fn from(id: CodecId) -> Self {
        id.0
    }
}

impl fmt::Display for CodecId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Fixed 4-byte wire header prepended to every stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// Wire header version (currently [`Header::VERSION`]).
    pub version: u8,
    /// Serializer format identifier.
    pub serializer_id: SerializerId,
    /// Compression codec identifier.
    pub codec_id: CodecId,
}

impl Header {
    /// Magic prefix byte identifying a `rediscache` payload.
    pub const MAGIC: u8 = 0xC1;
    /// Current supported wire header version.
    pub const VERSION: u8 = 0x01;
    /// Fixed wire header size in bytes.
    pub const LEN: usize = 4;

    /// Create a new header with the current [`Header::VERSION`].
    pub const fn new(serializer_id: SerializerId, codec_id: CodecId) -> Self {
        Self {
            version: Self::VERSION,
            serializer_id,
            codec_id,
        }
    }

    /// Encode this header into its 4-byte wire representation.
    pub const fn encode(&self) -> [u8; Self::LEN] {
        [
            Self::MAGIC,
            self.version,
            self.serializer_id.as_u8(),
            self.codec_id.as_u8(),
        ]
    }

    /// Strictly parse a 4-byte wire header and return `(header, payload_slice)` with zero allocations.
    pub fn parse(bytes: &[u8]) -> Result<(Self, &[u8]), HeaderError> {
        if bytes.len() < Self::LEN || bytes[0] != Self::MAGIC {
            return Err(HeaderError::Invalid);
        }
        if bytes[1] != Self::VERSION {
            return Err(HeaderError::UnsupportedVersion(bytes[1]));
        }
        let header = Self {
            version: bytes[1],
            serializer_id: SerializerId::from_raw(bytes[2]),
            codec_id: CodecId::from_raw(bytes[3]),
        };
        Ok((header, &bytes[Self::LEN..]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_round_trip() {
        let header = Header::new(SerializerId::MSGPACK, CodecId::ZSTD);
        let encoded = header.encode();
        assert_eq!(encoded, [0xC1, 0x01, 1, 6]);

        let mut buf = encoded.to_vec();
        buf.extend_from_slice(b"hello world");

        let (parsed, payload) = Header::parse(&buf).expect("valid header");
        assert_eq!(parsed, header);
        assert_eq!(payload, b"hello world");
    }

    #[test]
    fn header_empty_payload_is_valid() {
        let header = Header::new(SerializerId::JSON, CodecId::NONE);
        let encoded = header.encode();
        let (parsed, payload) = Header::parse(&encoded).expect("valid header with empty body");
        assert_eq!(parsed, header);
        assert!(payload.is_empty());
    }

    #[test]
    fn header_rejects_short_slices() {
        for len in 0..Header::LEN {
            let mut slice = vec![Header::MAGIC; len];
            if len > 1 {
                slice[1] = Header::VERSION;
            }
            assert_eq!(Header::parse(&slice), Err(HeaderError::Invalid));
        }
    }

    #[test]
    fn header_rejects_bad_magic() {
        let bad = [0x00, Header::VERSION, 1, 0, b'a'];
        assert_eq!(Header::parse(&bad), Err(HeaderError::Invalid));
    }

    #[test]
    fn header_rejects_unsupported_version() {
        let v0 = [Header::MAGIC, 0x00, 1, 0];
        assert_eq!(Header::parse(&v0), Err(HeaderError::UnsupportedVersion(0)));

        let v2 = [Header::MAGIC, 0x02, 1, 0];
        assert_eq!(Header::parse(&v2), Err(HeaderError::UnsupportedVersion(2)));
    }

    #[test]
    fn serializer_id_boundaries() {
        assert!(SerializerId::NONE.is_builtin());
        assert!(SerializerId::MSGPACK.is_builtin());
        assert!(SerializerId::JSON.is_builtin());
        assert!(!SerializerId::JSON.is_custom());

        assert!(matches!(
            SerializerId::custom(0),
            Err(BuildError::InvalidCustomSerializerId(0))
        ));
        assert!(matches!(
            SerializerId::custom(127),
            Err(BuildError::InvalidCustomSerializerId(127))
        ));

        let min_custom = SerializerId::custom(128).expect("128 is valid");
        assert!(min_custom.is_custom());
        assert!(!min_custom.is_builtin());
        assert_eq!(min_custom.as_u8(), 128);

        let max_custom = SerializerId::custom(255).expect("255 is valid");
        assert!(max_custom.is_custom());
        assert_eq!(max_custom.as_u8(), 255);
    }

    #[test]
    fn codec_id_boundaries() {
        assert!(CodecId::NONE.is_builtin());
        assert!(CodecId::ZSTD.is_builtin());
        assert!(!CodecId::ZSTD.is_custom());

        assert!(matches!(
            CodecId::custom(0),
            Err(BuildError::InvalidCustomCodecId(0))
        ));
        assert!(matches!(
            CodecId::custom(127),
            Err(BuildError::InvalidCustomCodecId(127))
        ));

        let min_custom = CodecId::custom(128).expect("128 is valid");
        assert!(min_custom.is_custom());
        assert!(!min_custom.is_builtin());
        assert_eq!(min_custom.as_u8(), 128);

        let max_custom = CodecId::custom(255).expect("255 is valid");
        assert!(max_custom.is_custom());
        assert_eq!(max_custom.as_u8(), 255);
    }
}
