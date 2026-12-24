//! Fluent builder and build-time validation for [`Cache`].

use std::fmt;
use std::sync::Arc;

use crate::backend::RedisBackend;
use crate::cache::{Cache, CacheInner};
use crate::compression::{CompressionCodec, NoCompression};
use crate::error::BuildError;
use crate::header::CodecId;
use crate::otel::Observer;
#[cfg(feature = "otel")]
use crate::otel::OtelConfig;
#[cfg(feature = "custom-serializers")]
use crate::serializer::CustomSerializer;
#[cfg(feature = "msgpack")]
use crate::serializer::MsgPackSerializer;
use crate::serializer::{RegisteredSerializer, SerializerConfig};

/// Fluent builder for configuring and validating a [`Cache`].
pub struct CacheBuilder<B> {
    backend: B,
    active_serializer: Option<RegisteredSerializer>,
    decode_serializers: Vec<RegisteredSerializer>,
    active_codec: Option<Arc<dyn CompressionCodec>>,
    decode_codecs: Vec<Arc<dyn CompressionCodec>>,
    min_compress_size: Option<usize>,
    #[cfg(feature = "tokio")]
    blocking_threshold: Option<usize>,
    key_prefix: Option<String>,
    mget_batch_size: Option<usize>,
    observer: Observer,
}

impl<B> fmt::Debug for CacheBuilder<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("CacheBuilder");
        s.field("backend", &std::any::type_name::<B>())
            .field(
                "active_serializer",
                &self.active_serializer.as_ref().map(|ser| ser.name()),
            )
            .field("decode_serializer_count", &self.decode_serializers.len())
            .field(
                "active_codec",
                &self.active_codec.as_ref().map(|c| c.name()),
            )
            .field("decode_codec_count", &self.decode_codecs.len())
            .field("min_compress_size", &self.min_compress_size);
        #[cfg(feature = "tokio")]
        s.field("blocking_threshold", &self.blocking_threshold);
        s.field("key_prefix", &self.key_prefix)
            .field("mget_batch_size", &self.mget_batch_size)
            .finish()
    }
}

impl<B: RedisBackend> CacheBuilder<B> {
    pub(crate) fn new(backend: B) -> Self {
        Self {
            backend,
            active_serializer: None,
            decode_serializers: Vec::new(),
            active_codec: None,
            decode_codecs: Vec::new(),
            min_compress_size: None,
            #[cfg(feature = "tokio")]
            blocking_threshold: None,
            key_prefix: None,
            mget_batch_size: None,
            observer: Observer::default(),
        }
    }

    /// Set the active serializer used for writes (also auto-registered for reads).
    ///
    /// Defaults to [`MsgPackSerializer::default()`] when the `msgpack` feature is enabled.
    #[allow(unreachable_code, unused_mut)]
    pub fn serializer(mut self, serializer: impl Into<SerializerConfig>) -> Self {
        self.active_serializer = Some(serializer.into().inner);
        self
    }

    /// Register an additional read-only serializer for zero-downtime format migration.
    #[allow(unreachable_code, unused_mut)]
    pub fn decode_serializer(mut self, serializer: impl Into<SerializerConfig>) -> Self {
        self.decode_serializers.push(serializer.into().inner);
        self
    }

    /// Register a custom serde serializer as the active writer (must have Format ID in `128..=255`).
    #[cfg(feature = "custom-serializers")]
    pub fn custom_serializer(mut self, serializer: impl CustomSerializer) -> Self {
        self.active_serializer = Some(RegisteredSerializer::Custom(Arc::new(serializer)));
        self
    }

    /// Register an additional read-only custom serializer (must have Format ID in `128..=255`).
    #[cfg(feature = "custom-serializers")]
    pub fn decode_custom_serializer(mut self, serializer: impl CustomSerializer) -> Self {
        self.decode_serializers
            .push(RegisteredSerializer::Custom(Arc::new(serializer)));
        self
    }

    /// Set the active compression codec used for writes (also auto-registered for reads).
    ///
    /// Defaults to [`NoCompression`] (`CodecId::NONE`).
    pub fn compression(mut self, codec: impl CompressionCodec + 'static) -> Self {
        self.active_codec = Some(Arc::new(codec));
        self
    }

    /// Register an additional read-only compression codec for zero-downtime codec migration.
    pub fn decode_compression(mut self, codec: impl CompressionCodec + 'static) -> Self {
        self.decode_codecs.push(Arc::new(codec));
        self
    }

    /// Skip compression and store with `CodecId::NONE` when the serialized payload
    /// is smaller than `bytes`. Defaults to `None` (always compress when a codec is set).
    pub fn min_compress_size(mut self, bytes: usize) -> Self {
        self.min_compress_size = Some(bytes);
        self
    }

    /// Offload compression and decompression to `tokio::task::spawn_blocking`
    /// when payload size is at least `bytes`. Defaults to `None` (inline execution).
    #[cfg(feature = "tokio")]
    pub fn blocking_threshold(mut self, bytes: usize) -> Self {
        self.blocking_threshold = Some(bytes);
        self
    }

    /// Optional prefix prepended to every key (e.g., `"users:"`).
    pub fn key_prefix(mut self, prefix: impl Into<String>) -> Self {
        let prefix = prefix.into();
        if prefix.is_empty() {
            self.key_prefix = None;
        } else {
            self.key_prefix = Some(prefix);
        }
        self
    }

    /// Chunk size for `mget` / `mget_ordered` commands to avoid overly large single commands.
    /// Defaults to `None` (single `MGET`). Must be `> 0` if set.
    pub fn mget_batch_size(mut self, batch_size: usize) -> Self {
        self.mget_batch_size = Some(batch_size);
        self
    }

    /// Configure OpenTelemetry metrics and/or tracing spans.
    #[cfg(feature = "otel")]
    pub fn otel(mut self, config: OtelConfig) -> Self {
        self.observer = config.build_observer();
        self
    }

    /// Validate all configuration and build the [`Cache`].
    ///
    /// Validates:
    /// - `mget_batch_size > 0` (when configured)
    /// - Active serializer is present (defaults to `MsgPackSerializer` if `msgpack` feature is on)
    /// - Custom serializer and codec IDs lie in `128..=255`
    /// - No duplicate serializer or codec IDs are registered
    pub fn build(self) -> Result<Cache<B>, BuildError> {
        if let Some(0) = self.mget_batch_size {
            return Err(BuildError::InvalidBatchSize);
        }

        // Resolve active serializer
        let active_serializer = match self.active_serializer {
            Some(ser) => ser,
            None => default_serializer()?,
        };

        // Validate and populate serializer lookup table
        let mut serializers: [Option<RegisteredSerializer>; 256] = std::array::from_fn(|_| None);
        let active_serializer_id =
            validate_and_insert_serializer(&mut serializers, active_serializer)?;

        for ser in self.decode_serializers {
            validate_and_insert_serializer(&mut serializers, ser)?;
        }

        // Validate and populate compression codec lookup table
        let mut codecs: [Option<Arc<dyn CompressionCodec>>; 256] = std::array::from_fn(|_| None);
        let mut explicitly_registered_codecs = [false; 256];

        // Always pre-register CodecId::NONE (NoCompression)
        codecs[CodecId::NONE.as_u8() as usize] = Some(Arc::new(NoCompression));

        let active_codec_id = match self.active_codec {
            Some(codec) => {
                validate_and_insert_codec(&mut codecs, &mut explicitly_registered_codecs, codec)?
            }
            None => CodecId::NONE,
        };

        for codec in self.decode_codecs {
            validate_and_insert_codec(&mut codecs, &mut explicitly_registered_codecs, codec)?;
        }

        let inner = Arc::new(CacheInner {
            active_serializer_id,
            serializers,
            active_codec_id,
            codecs,
            min_compress_size: self.min_compress_size,
            #[cfg(feature = "tokio")]
            blocking_threshold: self.blocking_threshold,
            key_prefix: self.key_prefix,
            mget_batch_size: self.mget_batch_size,
            observer: self.observer,
        });

        Ok(Cache::from_parts(self.backend, inner))
    }
}

#[cfg(feature = "msgpack")]
fn default_serializer() -> Result<RegisteredSerializer, BuildError> {
    Ok(RegisteredSerializer::MsgPack(MsgPackSerializer::default()))
}

#[cfg(not(feature = "msgpack"))]
fn default_serializer() -> Result<RegisteredSerializer, BuildError> {
    Err(BuildError::NoSerializerConfigured)
}

fn validate_and_insert_serializer(
    table: &mut [Option<RegisteredSerializer>; 256],
    ser: RegisteredSerializer,
) -> Result<crate::header::SerializerId, BuildError> {
    let id = ser.format_id();
    if ser.is_custom() && !id.is_custom() {
        return Err(BuildError::InvalidCustomSerializerId(id.as_u8()));
    }
    let idx = id.as_u8() as usize;
    if table[idx].is_some() {
        return Err(BuildError::DuplicateSerializerId(id.as_u8()));
    }
    table[idx] = Some(ser);
    Ok(id)
}

fn validate_and_insert_codec(
    table: &mut [Option<Arc<dyn CompressionCodec>>; 256],
    explicit: &mut [bool; 256],
    codec: Arc<dyn CompressionCodec>,
) -> Result<CodecId, BuildError> {
    let id = codec.codec_id();
    if !codec.is_builtin_codec() && !id.is_custom() {
        return Err(BuildError::InvalidCustomCodecId(id.as_u8()));
    }
    let idx = id.as_u8() as usize;
    if explicit[idx] {
        return Err(BuildError::DuplicateCodecId(id.as_u8()));
    }
    explicit[idx] = true;
    table[idx] = Some(codec);
    Ok(id)
}
