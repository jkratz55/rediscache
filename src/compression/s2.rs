//! S2 block compression codec (`CodecId::S2`, ID `4`).

use crate::compression::{CompressionCodec, DEFAULT_MAX_DECODED_SIZE};
use crate::error::CompressionError;
use crate::header::CodecId;

/// Compression effort level for [`S2Codec`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum S2Level {
    /// Fastest S2 block compression (`minlz::s2::encode`).
    #[default]
    Default,
    /// Better compression ratio at moderate CPU cost (`minlz::s2::encode_better`).
    Better,
    /// Highest S2 compression ratio (`minlz::s2::encode_best`).
    Best,
}

/// S2 block compression codec (`CodecId::S2`, ID `4`).
///
/// Inspects the S2 varint decoded length header in O(1) before allocating the output buffer.
#[derive(Debug, Clone, Copy)]
pub struct S2Codec {
    level: S2Level,
    max_decoded_size: Option<usize>,
}

impl Default for S2Codec {
    fn default() -> Self {
        Self::new(S2Level::Default)
    }
}

impl S2Codec {
    /// Create a new [`S2Codec`] with the given [`S2Level`] and [`DEFAULT_MAX_DECODED_SIZE`].
    pub const fn new(level: S2Level) -> Self {
        Self {
            level,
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

impl CompressionCodec for S2Codec {
    fn codec_id(&self) -> CodecId {
        CodecId::S2
    }

    fn name(&self) -> &'static str {
        "s2"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let compressed = match self.level {
            S2Level::Default => minlz::s2::encode(input),
            S2Level::Better => minlz::s2::encode_better(input),
            S2Level::Best => minlz::s2::encode_best(input),
        };
        Ok(compressed)
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let (decoded_len, _) =
            minlz::s2::decode_len(input).map_err(|source| CompressionError::Decompress {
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

        let out = minlz::s2::decode(input).map_err(|source| CompressionError::Decompress {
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
