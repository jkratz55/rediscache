//! Compression subsystem with bounded decompression to guard against decompression bombs.

#[cfg(feature = "flate")]
pub mod flate;
#[cfg(feature = "gzip")]
pub mod gzip;
#[cfg(feature = "lz4")]
pub mod lz4;
#[cfg(feature = "s2")]
pub mod s2;
#[cfg(feature = "snappy")]
pub mod snappy;
#[cfg(feature = "zstd")]
pub mod zstd;

use std::fmt;
#[cfg(any(feature = "flate", feature = "gzip", feature = "zstd"))]
use std::io::Read;

use crate::error::{BoxError, CompressionError};
use crate::header::CodecId;

#[cfg(feature = "flate")]
pub use self::flate::FlateCodec;
#[cfg(feature = "gzip")]
pub use self::gzip::GzipCodec;
#[cfg(feature = "lz4")]
pub use self::lz4::Lz4Codec;
#[cfg(feature = "s2")]
pub use self::s2::{S2Codec, S2Level};
#[cfg(feature = "snappy")]
pub use self::snappy::SnappyCodec;
#[cfg(feature = "zstd")]
pub use self::zstd::ZstdCodec;

/// Default maximum decompressed payload size (64 MiB).
pub const DEFAULT_MAX_DECODED_SIZE: usize = 64 * 1024 * 1024;

/// Trait implemented by built-in and user-defined compression codecs.
///
/// Built-in codecs use IDs `0..=127`; custom codecs **must** use IDs in `128..=255`
/// (created via [`CodecId::custom`]).
pub trait CompressionCodec: Send + Sync + 'static {
    /// Wire header Codec ID (`0..=127` built-ins; `128..=255` custom).
    fn codec_id(&self) -> CodecId;

    /// Low-cardinality codec name for metrics and tracing spans (e.g., `"zstd"`, `"lz4"`, `"s2"`).
    fn name(&self) -> &'static str;

    /// Compress `input` bytes.
    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError>;

    /// Decompress `input` bytes, enforcing any configured `max_decoded_size`.
    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError>;

    /// Internal marker distinguishing built-in codecs (`0..=127`) from user-defined codecs (`128..=255`).
    #[doc(hidden)]
    fn is_builtin_codec(&self) -> bool {
        false
    }
}

/// Passthrough codec (`CodecId::NONE`, ID `0`).
///
/// Always pre-registered in every [`crate::Cache`] decode table so uncompressed payloads
/// (including those below `min_compress_size`) decode seamlessly.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoCompression;

impl CompressionCodec for NoCompression {
    fn codec_id(&self) -> CodecId {
        CodecId::NONE
    }

    fn name(&self) -> &'static str {
        "none"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        Ok(input.to_vec())
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        Ok(input.to_vec())
    }

    fn is_builtin_codec(&self) -> bool {
        true
    }
}

/// Closure-backed helper for defining a custom [`CompressionCodec`] without writing a new type.
pub struct CustomCodec<C, D> {
    id: CodecId,
    name: &'static str,
    compress_fn: C,
    decompress_fn: D,
}

impl<C, D> fmt::Debug for CustomCodec<C, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CustomCodec")
            .field("codec_id", &self.id)
            .field("name", &self.name)
            .finish()
    }
}

impl<C, D> CustomCodec<C, D>
where
    C: Fn(&[u8]) -> Result<Vec<u8>, BoxError> + Send + Sync + 'static,
    D: Fn(&[u8]) -> Result<Vec<u8>, BoxError> + Send + Sync + 'static,
{
    /// Create a custom compression codec with a custom [`CodecId`] (`128..=255`).
    pub fn new(id: CodecId, name: &'static str, compress_fn: C, decompress_fn: D) -> Self {
        Self {
            id,
            name,
            compress_fn,
            decompress_fn,
        }
    }
}

impl<C, D> CompressionCodec for CustomCodec<C, D>
where
    C: Fn(&[u8]) -> Result<Vec<u8>, BoxError> + Send + Sync + 'static,
    D: Fn(&[u8]) -> Result<Vec<u8>, BoxError> + Send + Sync + 'static,
{
    fn codec_id(&self) -> CodecId {
        self.id
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        (self.compress_fn)(input).map_err(|source| CompressionError::Compress {
            codec: self.name,
            source,
        })
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        (self.decompress_fn)(input).map_err(|source| CompressionError::Decompress {
            codec: self.name,
            source,
        })
    }
}

/// Read from a streaming decompression reader while strictly bounding the maximum output size.
#[cfg(any(feature = "flate", feature = "gzip", feature = "zstd"))]
pub(crate) fn read_bounded<R: Read>(
    mut reader: R,
    codec: &'static str,
    max_decoded_size: Option<usize>,
) -> Result<Vec<u8>, CompressionError> {
    let mut out = Vec::new();
    match max_decoded_size {
        Some(limit) => {
            let cap = (limit as u64).saturating_add(1);
            reader.take(cap).read_to_end(&mut out).map_err(|source| {
                CompressionError::Decompress {
                    codec,
                    source: Box::new(source),
                }
            })?;
            if out.len() > limit {
                return Err(CompressionError::MaxDecodedSizeExceeded { codec, limit });
            }
        }
        None => {
            reader
                .read_to_end(&mut out)
                .map_err(|source| CompressionError::Decompress {
                    codec,
                    source: Box::new(source),
                })?;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pseudo_random_bytes(len: usize) -> Vec<u8> {
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            out.push((state & 0xFF) as u8);
        }
        out
    }

    fn verify_codec_round_trips(codec: &dyn CompressionCodec, expect_corrupt_err: bool) {
        let cases: Vec<Vec<u8>> = vec![
            Vec::new(),
            b"small payload".to_vec(),
            vec![b'A'; 1024 * 1024], // 1 MiB repetitive
            pseudo_random_bytes(64 * 1024),
        ];

        for payload in &cases {
            let compressed = codec.compress(payload).expect("compression should succeed");
            let decompressed = codec
                .decompress(&compressed)
                .expect("decompression should succeed");
            assert_eq!(&decompressed, payload, "codec '{}' mismatch", codec.name());
        }

        if expect_corrupt_err {
            let garbage = [0xFFu8, 0x00, 0xFE, 0x01, 0xDE, 0xAD, 0xBE, 0xEF];
            assert!(
                codec.decompress(&garbage).is_err(),
                "codec '{}' should reject corrupt bytes",
                codec.name()
            );
        }
    }

    #[test]
    fn all_enabled_codecs_round_trip() {
        verify_codec_round_trips(&NoCompression, false);

        #[cfg(feature = "flate")]
        verify_codec_round_trips(&FlateCodec::default(), true);

        #[cfg(feature = "gzip")]
        verify_codec_round_trips(&GzipCodec::default(), true);

        #[cfg(feature = "lz4")]
        verify_codec_round_trips(&Lz4Codec::default(), true);

        #[cfg(feature = "s2")]
        {
            verify_codec_round_trips(&S2Codec::default(), true);
            verify_codec_round_trips(&S2Codec::new(S2Level::Better), true);
            verify_codec_round_trips(&S2Codec::new(S2Level::Best), true);
        }

        #[cfg(feature = "snappy")]
        verify_codec_round_trips(&SnappyCodec::default(), true);

        #[cfg(feature = "zstd")]
        verify_codec_round_trips(&ZstdCodec::default(), true);
    }

    #[test]
    fn custom_codec_helper_round_trips() {
        let codec = CustomCodec::new(
            CodecId::custom(210).unwrap(),
            "xor-42",
            |input| Ok(input.iter().map(|b| b ^ 0x42).collect()),
            |input| Ok(input.iter().map(|b| b ^ 0x42).collect()),
        );
        assert_eq!(codec.codec_id(), CodecId::custom(210).unwrap());
        assert_eq!(codec.name(), "xor-42");
        verify_codec_round_trips(&codec, false);
    }
}
