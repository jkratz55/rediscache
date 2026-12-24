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

## Benchmarks

Measured with `cargo bench --all-features --bench codecs` ([benches/codecs.rs](benches/codecs.rs)) on an **Apple M5 Max** (macOS 27.3, `rustc 1.100.1`). Each entry reports the Criterion round-trip point estimate (encode + decode or compress + decompress), throughput, and encoded byte size for a structured `BenchPayload` with a compressible text body of 128 B, 4 KiB, or 128 KiB.

> **Note:** Real-world compression ratios depend heavily on payload entropy; repetitive JSON/text compresses much further than high-entropy or already-compressed binary data.

### Serializers (Serialize + Deserialize Round-Trip)

| Serializer | 128 B | 4 KiB | 128 KiB |
|---|---:|---:|---:|
| `MsgPack` (named, default) | 266 ns (`459 MiB/s`, `180 B`) | 480 ns (`7.95 GiB/s`, `4,125 B`) | 6.44 µs (`18.95 GiB/s`, `131,089 B`) |
| `MsgPack` (compact) | 219 ns (`557 MiB/s`, `153 B`) | 409 ns (`9.34 GiB/s`, `4,098 B`) | 7.89 µs (`15.48 GiB/s`, `131,062 B`) |
| `Json` | 305 ns (`400 MiB/s`, `209 B`) | 1.76 µs (`2.17 GiB/s`, `4,153 B`) | 54.46 µs (`2.24 GiB/s`, `131,115 B`) |

### Compression Codecs (Compress + Decompress Round-Trip on MsgPack Payload)

| Codec | 128 B (`180 B` raw) | 4 KiB (`4,125 B` raw) | 128 KiB (`131,089 B` raw) |
|---|---:|---:|---:|
| `none` *(copy baseline)* | 30.4 ns (`5.51 GiB/s`, `180 B`) | 107 ns (`35.89 GiB/s`, `4,125 B`) | 4.61 µs (`26.49 GiB/s`, `131,089 B`) |
| `s2` (`S2Level::Default`) | 101 ns (`1.66 GiB/s`, `129 B`) | 580 ns (`6.62 GiB/s`, `133 B`) | 8.53 µs (`14.31 GiB/s`, `137 B`) |
| `lz4` | 357 ns (`481 MiB/s`, `140 B`) | 672 ns (`5.71 GiB/s`, `151 B`) | 15.06 µs (`8.11 GiB/s`, `651 B`) |
| `snappy` | 101 ns (`1.66 GiB/s`, `134 B`) | 1.48 µs (`2.60 GiB/s`, `316 B`) | 15.26 µs (`8.00 GiB/s`, `6,348 B`) |
| `zstd` (level 3) | 5.45 µs (`31.5 MiB/s`, `130 B`) | 7.95 µs (`495 MiB/s`, `137 B`) | 31.41 µs (`3.89 GiB/s`, `149 B`) |
| `gzip` (default level 6) | 16.27 µs (`10.5 MiB/s`, `143 B`) | 16.35 µs (`241 MiB/s`, `165 B`) | 123.87 µs (`1.01 GiB/s`, `546 B`) |
| `flate` (default level 6) | 15.06 µs (`11.4 MiB/s`, `125 B`) | 15.15 µs (`260 MiB/s`, `147 B`) | 134.82 µs (`927 MiB/s`, `528 B`) |

*(Note: `Cache::get` uses a zero-copy `Cow::Borrowed` fast path when `CodecId::NONE` is stored, avoiding even the copy shown in the `none` codec baseline above. Setting `min_compress_size` — e.g. `256` to `1024` bytes — avoids paying `zstd`/`gzip`/`flate` setup latency on small entries.)*

## Examples

Runnable examples live under [`examples/`](examples/):

```bash
# Standalone in-memory examples (no Redis required)
cargo run --example migration --all-features
cargo run --example otel --all-features

# Live Redis / Valkey / Dragonfly example
REDIS_URL=redis://127.0.0.1:6379 cargo run --example basic --all-features
```

## Testing & Benchmarks

```bash
# Run unit, migration, security limit, and OTel tests (no Redis required)
cargo test --all-features

# Run live integration tests against Redis 7+ / Valkey 8+ / Dragonfly
REDIS_URL=redis://127.0.0.1:6379 cargo test --all-features --test redis_integration -- --ignored

# Run Criterion serializer & compression benchmarks
cargo bench --all-features
```
