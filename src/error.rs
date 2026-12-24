//! Error types for `rediscache`.

use std::fmt;

/// Convenience alias for a boxed, thread-safe error.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Errors returned by a [`crate::backend::RedisBackend`] implementation.
#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    /// Error originating from the `redis` crate.
    #[error(transparent)]
    Redis(#[from] redis::RedisError),

    /// Error originating from a custom or test backend implementation.
    #[error("{0}")]
    Other(#[source] BoxError),
}

impl BackendError {
    /// Wrap an arbitrary error into a [`BackendError::Other`].
    pub fn other(err: impl Into<BoxError>) -> Self {
        Self::Other(err.into())
    }

    /// Construct a [`BackendError::Other`] from a displayable message.
    pub fn message(msg: impl fmt::Display) -> Self {
        Self::Other(msg.to_string().into())
    }
}

/// Errors returned when validating and constructing a [`crate::Cache`] via [`crate::CacheBuilder`].
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// A custom serializer used an ID outside the user-defined `128..=255` range.
    #[error("custom serializer ID {0} is out of range (must be 128..=255)")]
    InvalidCustomSerializerId(u8),

    /// A custom compression codec used an ID outside the user-defined `128..=255` range.
    #[error("custom compression codec ID {0} is out of range (must be 128..=255)")]
    InvalidCustomCodecId(u8),

    /// Two serializers were registered with the same wire format ID.
    #[error("duplicate serializer ID registered: {0}")]
    DuplicateSerializerId(u8),

    /// Two compression codecs were registered with the same wire codec ID.
    #[error("duplicate compression codec ID registered: {0}")]
    DuplicateCodecId(u8),

    /// No active serializer was configured and no default serializer feature is enabled.
    #[error(
        "no serializer configured; enable a serializer feature or register a custom serializer"
    )]
    NoSerializerConfigured,

    /// `mget_batch_size` was configured with `0`.
    #[error("mget_batch_size must be greater than 0")]
    InvalidBatchSize,
}

/// Errors returned by compression and decompression operations.
#[derive(Debug, thiserror::Error)]
pub enum CompressionError {
    /// Decompressed data exceeded the codec's configured maximum decoded size.
    #[error(
        "decompressed payload exceeded max decoded size limit of {limit} bytes for codec '{codec}'"
    )]
    MaxDecodedSizeExceeded {
        /// Low-cardinality codec name.
        codec: &'static str,
        /// Configured byte limit that was exceeded.
        limit: usize,
    },

    /// Compression level is outside the valid range for the codec.
    #[error("invalid compression level {level} for codec '{codec}' (valid range: {min}..={max})")]
    InvalidLevel {
        /// Low-cardinality codec name.
        codec: &'static str,
        /// Provided compression level.
        level: i32,
        /// Minimum allowed level.
        min: i32,
        /// Maximum allowed level.
        max: i32,
    },

    /// Failed to compress a payload.
    #[error("compression failed for codec '{codec}': {source}")]
    Compress {
        /// Low-cardinality codec name.
        codec: &'static str,
        /// Underlying codec error.
        #[source]
        source: BoxError,
    },

    /// Failed to decompress a payload.
    #[error("decompression failed for codec '{codec}': {source}")]
    Decompress {
        /// Low-cardinality codec name.
        codec: &'static str,
        /// Underlying codec error.
        #[source]
        source: BoxError,
    },
}

/// Errors returned when parsing the 4-byte wire header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HeaderError {
    /// Payload was shorter than 4 bytes or did not start with the `0xC1` magic byte.
    #[error("invalid or missing value header")]
    Invalid,

    /// Header version byte is not supported by this version of `rediscache`.
    #[error("unsupported header version: {0}")]
    UnsupportedVersion(u8),
}

/// Top-level error type for all cache operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Error from the underlying Redis / Valkey / Dragonfly backend.
    #[error("redis backend error: {0}")]
    Backend(#[from] BackendError),

    /// Failed to serialize a value before writing to the cache.
    #[error("serialization failed with '{serializer}': {source}")]
    Serialization {
        /// Low-cardinality serializer name.
        serializer: &'static str,
        /// Underlying serialization error.
        #[source]
        source: BoxError,
    },

    /// Failed to deserialize cached bytes into the requested Rust type.
    #[error("deserialization failed with '{serializer}': {source}")]
    Deserialization {
        /// Low-cardinality serializer name.
        serializer: &'static str,
        /// Underlying deserialization error.
        #[source]
        source: BoxError,
    },

    /// Compression or decompression failed.
    #[error(transparent)]
    Compression(#[from] CompressionError),

    /// Wire header was missing, corrupt, or had an unsupported version.
    #[error(transparent)]
    Header(#[from] HeaderError),

    /// Wire header referenced a serializer ID that is not registered on this cache.
    #[error("unsupported serializer ID in header: {0}")]
    UnsupportedSerializer(u8),

    /// Wire header referenced a compression codec ID that is not registered on this cache.
    #[error("unsupported compression codec ID in header: {0}")]
    UnsupportedCodec(u8),

    /// Caller provided an invalid TTL (e.g., `Duration::ZERO` or `Ttl::Keep` where unsupported).
    #[error("invalid TTL: {0}")]
    InvalidTtl(&'static str),
}

impl Error {
    /// Returns `true` if this error was caused by exceeding `max_decoded_size`.
    pub fn is_max_decoded_size_exceeded(&self) -> bool {
        matches!(
            self,
            Self::Compression(CompressionError::MaxDecodedSizeExceeded { .. })
        )
    }

    /// Returns `true` if the wire header referenced an unsupported version, serializer, or codec.
    pub fn is_unsupported_format(&self) -> bool {
        matches!(
            self,
            Self::Header(HeaderError::UnsupportedVersion(_))
                | Self::UnsupportedSerializer(_)
                | Self::UnsupportedCodec(_)
        )
    }

    /// Returns `true` if the wire header was missing or malformed.
    pub fn is_invalid_header(&self) -> bool {
        matches!(self, Self::Header(HeaderError::Invalid))
    }

    /// Returns `true` if this error originated from the Redis backend.
    pub fn is_backend_error(&self) -> bool {
        matches!(self, Self::Backend(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helper_predicates_match_expected_variants() {
        let size_err = Error::from(CompressionError::MaxDecodedSizeExceeded {
            codec: "zstd",
            limit: 1024,
        });
        assert!(size_err.is_max_decoded_size_exceeded());
        assert!(!size_err.is_unsupported_format());
        assert!(!size_err.is_invalid_header());
        assert!(!size_err.is_backend_error());

        let unsup_ser = Error::UnsupportedSerializer(99);
        assert!(unsup_ser.is_unsupported_format());

        let unsup_codec = Error::UnsupportedCodec(99);
        assert!(unsup_codec.is_unsupported_format());

        let unsup_ver = Error::from(HeaderError::UnsupportedVersion(2));
        assert!(unsup_ver.is_unsupported_format());
        assert!(!unsup_ver.is_invalid_header());

        let invalid_hdr = Error::from(HeaderError::Invalid);
        assert!(invalid_hdr.is_invalid_header());
        assert!(!invalid_hdr.is_unsupported_format());

        let backend_err = Error::from(BackendError::message("connection refused"));
        assert!(backend_err.is_backend_error());
    }
}
