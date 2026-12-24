//! Idiomatic async Rust caching library for Redis, Valkey, and Dragonfly.
//!
//! # Key Features
//!
//! - **Single unified [`Cache`] type**: Store and retrieve arbitrary `Serialize` /
//!   `DeserializeOwned` types on the same cheaply cloneable `Cache` instance.
//! - **Self-describing 4-byte wire header**: Prefix every stored value with
//!   `[0xC1, 0x01, serializer_id, codec_id]` to enable zero-downtime serializer and
//!   compression codec migrations without flushing the cache.
//! - **Bounded decompression**: All built-in codecs enforce `max_decoded_size` (default 64 MiB)
//!   to protect against decompression bombs.
//! - **First-class observability**: Optional OpenTelemetry metrics/tracing (`otel` feature) and
//!   `tracing` crate spans (`tracing` feature).
//!
//! # Quick Start
//!
//! ```rust
//! # #[cfg(all(feature = "msgpack", feature = "json", feature = "zstd", feature = "test-utils"))]
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use std::time::Duration;
//! use rediscache::{Cache, Ttl};
//! use rediscache::backend::InMemoryBackend;
//! use rediscache::compression::ZstdCodec;
//! use rediscache::serializer::{JsonSerializer, MsgPackSerializer};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! struct User {
//!     id: u64,
//!     name: String,
//! }
//!
//! let cache = Cache::builder(InMemoryBackend::new())
//!     .serializer(MsgPackSerializer::default())
//!     .decode_serializer(JsonSerializer)
//!     .compression(ZstdCodec::new(3)?.with_max_decoded_size(16 * 1024 * 1024))
//!     .min_compress_size(256)
//!     .key_prefix("app:")
//!     .build()?;
//!
//! let user = User { id: 42, name: "Ada".to_string() };
//! cache.set("user:42", &user, Duration::from_secs(300)).await?;
//! assert_eq!(cache.get::<User>("user:42").await?, Some(user));
//! # Ok(())
//! # }
//! # #[cfg(all(feature = "msgpack", feature = "json", feature = "zstd", feature = "test-utils"))]
//! # tokio::runtime::Runtime::new().unwrap().block_on(example()).unwrap();
//! ```

#![warn(missing_docs)]

pub mod backend;
pub mod builder;
pub mod cache;
pub mod compression;
pub mod error;
pub mod header;
pub mod otel;
pub mod serializer;
pub mod ttl;

pub use crate::backend::{RedisBackend, SetCondition};
pub use crate::builder::CacheBuilder;
pub use crate::cache::{Cache, RawEntry};
pub use crate::error::{BackendError, BoxError, BuildError, CompressionError, Error, HeaderError};
pub use crate::header::{CodecId, Header, SerializerId};
pub use crate::ttl::{RawTtl, Ttl, TtlStatus};
