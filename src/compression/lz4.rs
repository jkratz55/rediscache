//! LZ4 size-prepended block compression codec (`CodecId::LZ4`, ID `3`).

use crate::compression::{CompressionCodec, DEFAULT_MAX_DECODED_SIZE};
use crate::error::CompressionError;
use crate::header::CodecId;

/// Size-prepended LZ4 block compression codec (`CodecId::LZ4`, ID `3`).
///
/// Inspects the prepended uncompressed size header in O(1) before allocating any decompression
/// buffer, preventing memory exhaustion from maliciously crafted payloads.
#[derive(Debug, Clone, Copy)]
pub struct Lz4Codec {
    max_decoded_size: Option<usize>,
}

impl Default for Lz4Codec {
    fn default() -> Self {
        Self::new()
    }
}

impl Lz4Codec {
    /// Create a new [`Lz4Codec`] with [`DEFAULT_MAX_DECODED_SIZE`].
    pub const fn new() -> Self {
        Self {
            max_decoded_size: Some(DEFAULT_MAX_DECODED_SIZE),
        }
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

impl CompressionCodec for Lz4Codec {
    fn codec_id(&self) -> CodecId {
        CodecId::LZ4
    }

    fn name(&self) -> &'static str {
        "lz4"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        Ok(lz4_flex::block::compress_prepend_size(input))
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let (uncompressed_size, rest) =
            lz4_flex::block::uncompressed_size(input).map_err(|source| {
                CompressionError::Decompress {
                    codec: self.name(),
                    source: Box::new(source),
                }
            })?;

        if let Some(limit) = self.max_decoded_size
            && uncompressed_size > limit
        {
            return Err(CompressionError::MaxDecodedSizeExceeded {
                codec: self.name(),
                limit,
            });
        }

        let out = lz4_flex::block::decompress(rest, uncompressed_size).map_err(|source| {
            CompressionError::Decompress {
                codec: self.name(),
                source: Box::new(source),
            }
        })?;

        if let Some(limit) = self.max_decoded_size
            && out.len() > limit
        {
            return Err(CompressionError::MaxDecodedSizeExceeded {
                codec: self.name(),
                limit,
            });
        }

        Ok(out)
    }

    fn is_builtin_codec(&self) -> bool {
        true
    }
}
