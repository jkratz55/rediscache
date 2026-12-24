//! Snappy block compression codec (`CodecId::SNAPPY`, ID `5`).

use crate::compression::{CompressionCodec, DEFAULT_MAX_DECODED_SIZE};
use crate::error::CompressionError;
use crate::header::CodecId;

/// Snappy block compression codec (`CodecId::SNAPPY`, ID `5`).
///
/// Inspects the Snappy uncompressed length prefix in O(1) before allocating the output buffer.
#[derive(Debug, Clone, Copy)]
pub struct SnappyCodec {
    max_decoded_size: Option<usize>,
}

impl Default for SnappyCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl SnappyCodec {
    /// Create a new [`SnappyCodec`] with [`DEFAULT_MAX_DECODED_SIZE`].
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

impl CompressionCodec for SnappyCodec {
    fn codec_id(&self) -> CodecId {
        CodecId::SNAPPY
    }

    fn name(&self) -> &'static str {
        "snappy"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        snap::raw::Encoder::new()
            .compress_vec(input)
            .map_err(|source| CompressionError::Compress {
                codec: self.name(),
                source: Box::new(source),
            })
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let decoded_len =
            snap::raw::decompress_len(input).map_err(|source| CompressionError::Decompress {
                codec: self.name(),
                source: Box::new(source),
            })?;

        if let Some(limit) = self.max_decoded_size
            && decoded_len > limit
        {
            return Err(CompressionError::MaxDecodedSizeExceeded {
                codec: self.name(),
                limit,
            });
        }

        let out = snap::raw::Decoder::new()
            .decompress_vec(input)
            .map_err(|source| CompressionError::Decompress {
                codec: self.name(),
                source: Box::new(source),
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
