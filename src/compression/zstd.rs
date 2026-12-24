//! Zstandard compression codec (`CodecId::ZSTD`, ID `6`).

use crate::compression::{CompressionCodec, DEFAULT_MAX_DECODED_SIZE, read_bounded};
use crate::error::CompressionError;
use crate::header::CodecId;

/// Zstandard (RFC 8878) compression codec (`CodecId::ZSTD`, ID `6`).
#[derive(Debug, Clone, Copy)]
pub struct ZstdCodec {
    level: i32,
    max_decoded_size: Option<usize>,
}

impl Default for ZstdCodec {
    fn default() -> Self {
        Self {
            level: 3,
            max_decoded_size: Some(DEFAULT_MAX_DECODED_SIZE),
        }
    }
}

impl ZstdCodec {
    /// Create a new [`ZstdCodec`] with the given compression level and [`DEFAULT_MAX_DECODED_SIZE`].
    ///
    /// Validates `level` against `zstd::compression_level_range()`.
    pub fn new(level: i32) -> Result<Self, CompressionError> {
        let range = zstd::compression_level_range();
        if !range.contains(&level) {
            return Err(CompressionError::InvalidLevel {
                codec: "zstd",
                level,
                min: *range.start(),
                max: *range.end(),
            });
        }
        Ok(Self {
            level,
            max_decoded_size: Some(DEFAULT_MAX_DECODED_SIZE),
        })
    }

    /// Set the maximum allowed decompressed payload size in bytes.
    pub const fn with_max_decoded_size(mut self, limit: usize) -> Self {
        self.max_decoded_size = Some(limit);
        self
    }

    /// Disable the decompressed payload size limit.
    pub const fn with_unlimited_decoded_size(mut self) -> Self {
        self.max_decoded_size = None;
        self
    }
}

impl CompressionCodec for ZstdCodec {
    fn codec_id(&self) -> CodecId {
        CodecId::ZSTD
    }

    fn name(&self) -> &'static str {
        "zstd"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        zstd::stream::encode_all(input, self.level).map_err(|source| CompressionError::Compress {
            codec: self.name(),
            source: Box::new(source),
        })
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let decoder =
            zstd::stream::read::Decoder::new(input).map_err(|source| {
                CompressionError::Decompress {
                    codec: self.name(),
                    source: Box::new(source),
                }
            })?;
        read_bounded(decoder, self.name(), self.max_decoded_size)
    }

    fn is_builtin_codec(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zstd_validates_compression_level() {
        assert!(ZstdCodec::new(3).is_ok());
        let max = *zstd::compression_level_range().end();
        assert!(matches!(
            ZstdCodec::new(max + 100),
            Err(CompressionError::InvalidLevel { codec: "zstd", .. })
        ));
    }
}
