//! Raw DEFLATE compression codec (`CodecId::FLATE`, ID `1`).

use std::io::Write;

use flate2::Compression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;

use crate::compression::{CompressionCodec, DEFAULT_MAX_DECODED_SIZE, read_bounded};
use crate::error::CompressionError;
use crate::header::CodecId;

/// Raw DEFLATE (RFC 1951) compression codec (`CodecId::FLATE`, ID `1`).
#[derive(Debug, Clone, Copy)]
pub struct FlateCodec {
    level: Compression,
    max_decoded_size: Option<usize>,
}

impl Default for FlateCodec {
    fn default() -> Self {
        Self::new(Compression::default())
    }
}

impl FlateCodec {
    /// Create a new [`FlateCodec`] with the given [`flate2::Compression`] level (0–9)
    /// and [`DEFAULT_MAX_DECODED_SIZE`].
    pub const fn new(level: Compression) -> Self {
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

impl CompressionCodec for FlateCodec {
    fn codec_id(&self) -> CodecId {
        CodecId::FLATE
    }

    fn name(&self) -> &'static str {
        "flate"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let mut encoder = DeflateEncoder::new(Vec::new(), self.level);
        encoder
            .write_all(input)
            .and_then(|()| encoder.finish())
            .map_err(|source| CompressionError::Compress {
                codec: self.name(),
                source: Box::new(source),
            })
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let decoder = DeflateDecoder::new(input);
        read_bounded(decoder, self.name(), self.max_decoded_size)
    }

    fn is_builtin_codec(&self) -> bool {
        true
    }
}
