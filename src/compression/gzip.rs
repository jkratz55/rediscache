//! Gzip compression codec (`CodecId::GZIP`, ID `2`).

use std::io::Write;

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;

use crate::compression::{CompressionCodec, DEFAULT_MAX_DECODED_SIZE, read_bounded};
use crate::error::CompressionError;
use crate::header::CodecId;

/// Gzip (RFC 1952) compression codec (`CodecId::GZIP`, ID `2`).
#[derive(Debug, Clone, Copy)]
pub struct GzipCodec {
    level: Compression,
    max_decoded_size: Option<usize>,
}

impl Default for GzipCodec {
    fn default() -> Self {
        Self::new(Compression::default())
    }
}

impl GzipCodec {
    /// Create a new [`GzipCodec`] with the given [`flate2::Compression`] level (0–9)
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

impl CompressionCodec for GzipCodec {
    fn codec_id(&self) -> CodecId {
        CodecId::GZIP
    }

    fn name(&self) -> &'static str {
        "gzip"
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let mut encoder = GzEncoder::new(Vec::new(), self.level);
        encoder
            .write_all(input)
            .and_then(|()| encoder.finish())
            .map_err(|source| CompressionError::Compress {
                codec: self.name(),
                source: Box::new(source),
            })
    }

    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
        let decoder = GzDecoder::new(input);
        read_bounded(decoder, self.name(), self.max_decoded_size)
    }

    fn is_builtin_codec(&self) -> bool {
        true
    }
}
