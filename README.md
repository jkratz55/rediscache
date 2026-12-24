# `rediscache`

Idiomatic, production-ready async Rust caching library for **Redis, Valkey, and Dragonfly** (any RESP-compatible server).

## Features

- **Single Unified `Cache` Type:** Store and retrieve arbitrary `Serialize` / `DeserializeOwned` types from a single cheaply cloneable `Cache` instance (`Clone + Send + Sync`, `&self` methods).
- **Self-Describing 4-Byte Wire Header:** Every stored value is prefixed with `[0xC1, 0x01, serializer_id, codec_id]`, enabling zero-downtime serializer and compression codec migrations without flushing the cache.
- **Serde-First Serialization + Custom Extensions:** Zero-overhead monomorphized built-in MessagePack (`rmp-serde`, named struct maps by default for rolling-deploy schema evolution safety) and JSON (`serde_json`), plus pluggable custom serializers (`ID 128..=255`) via `erased-serde`.
- **Full Compression Codec Suite + Decompression Bomb Protection:** Feature-gated `flate`, `gzip`, `lz4`, `s2`, `snappy`, and `zstd` codecs plus `none` and custom codecs (`ID 128..=255`), all strictly enforcing `max_decoded_size` (64 MiB default) before or while allocating.
- **First-Class OpenTelemetry & `tracing` Observability:** Built-in OTel metrics and tracing spans configured once on `CacheBuilder::otel(OtelConfig)`, plus independent `tracing` crate spans (`feature = "tracing"`).
- **Clean Backend Abstraction:** Supports `redis::aio::ConnectionManager` (default), `redis::aio::MultiplexedConnection`, `redis::cluster_async::ClusterConnection` (`feature = "cluster"`), and a deterministic `InMemoryBackend` (`feature = "test-utils"`).

## Quick Start

```rust,no_run
use std::collections::HashMap;
use std::time::Duration;
use rediscache::{Cache, Ttl};
use rediscache::serializer::{JsonSerializer, MsgPackSerializer};
use rediscache::compression::{GzipCodec, ZstdCodec};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct User {
    id: u64,
    name: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct AppSettings {
    dark_mode: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = redis::Client::open("redis://127.0.0.1:6379")?;
    let conn = client.get_connection_manager().await?;

    let cache = Cache::builder(conn)
        .serializer(MsgPackSerializer::default())
        .decode_serializer(JsonSerializer) // still read old JSON entries during rollout
        .compression(ZstdCodec::new(3)?.with_max_decoded_size(16 * 1024 * 1024))
        .decode_compression(GzipCodec::default()) // still read old Gzip entries
        .min_compress_size(256)
        .key_prefix("app:")
        .mget_batch_size(500)
        .build()?;

    let user = User { id: 42, name: "Ada".into() };
    cache.set("user:42", &user, Duration::from_secs(300)).await?;

    let fetched: Option<User> = cache.get("user:42").await?;
    let settings: Option<AppSettings> = cache.get("settings:global").await?;
    let users: HashMap<String, User> = cache.mget(&["user:42", "user:43"]).await?;
    let _ = (fetched, settings, users);
    Ok(())
}
```

## Cargo Features

| Feature | Default | Description |
|---|:-:|---|
| `msgpack` | Yes | Built-in MessagePack serializer (`rmp-serde`) |
| `json` | Yes | Built-in JSON serializer (`serde_json`) |
| `custom-serializers` | Yes | Custom Serde serializers (`ID 128..=255`) via `erased-serde` |
| `tokio` | Yes | Tokio runtime support, `ConnectionManager`, `MultiplexedConnection`, `blocking_threshold` |
| `cluster` | No | Redis / Valkey Cluster support (`ClusterConnection`) |
| `flate` | No | Raw DEFLATE codec (`flate2`) |
| `gzip` | No | Gzip codec (`flate2`) |
| `lz4` | No | Size-prepended LZ4 block codec (`lz4_flex`) |
| `s2` | No | S2 block codec (`minlz`) |
| `snappy` | No | Snappy block codec (`snap`) |
| `zstd` | No | Zstandard codec (`zstd`) |
| `all-compression` | No | Enables all 6 compression codecs |
| `otel` | No | OpenTelemetry metrics and tracing spans (`OtelConfig`) |
| `tracing` | No | Lightweight `tracing` crate spans |
| `test-utils` | No | Exports deterministic `InMemoryBackend` for downstream unit tests |
| `full` | No | Enables `default`, `all-compression`, `cluster`, `otel`, and `tracing` |

## Testing & Benchmarks

```bash
# Run unit, migration, security limit, and OTel tests (no Redis required)
cargo test --all-features

# Run live integration tests against Redis 7+ / Valkey 8+ / Dragonfly
REDIS_URL=redis://127.0.0.1:6379 cargo test --all-features --test redis_integration -- --ignored

# Run Criterion serializer & compression benchmarks
cargo bench --all-features
```
