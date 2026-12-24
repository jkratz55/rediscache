//! Zero-downtime serializer and compression codec migration example.
//!
//! Runs completely in memory (no Redis server required):
//! ```bash
//! cargo run --example migration --all-features
//! ```

use rediscache::backend::InMemoryBackend;
use rediscache::compression::{GzipCodec, ZstdCodec};
use rediscache::serializer::{JsonSerializer, MsgPackSerializer};
use rediscache::{Cache, Ttl};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Session {
    user_id: u64,
    tenant: String,
    permissions: Vec<String>,
    notes: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Shared backing store representing your existing Redis/Valkey/Dragonfly cluster
    let store = InMemoryBackend::new();

    // --- Deployment v1: writes JSON + Gzip ---
    let v1_cache = Cache::builder(store.clone())
        .serializer(JsonSerializer)
        .compression(GzipCodec::default())
        .build()?;

    let old_session = Session {
        user_id: 101,
        tenant: "acme".to_string(),
        permissions: vec!["read".to_string(), "write".to_string()],
        notes: "legacy session payload ".repeat(16),
    };
    v1_cache
        .set("session:101", &old_session, Ttl::Persist)
        .await?;

    let v1_raw = v1_cache.inspect_raw("session:101").await?.unwrap();
    println!(
        "v1 wrote session:101 -> header={:?}, wire_len={} B",
        v1_raw.header?, v1_raw.raw_len
    );

    // --- Deployment v2: writes MsgPack + Zstd while decoding old JSON + Gzip ---
    let v2_cache = Cache::builder(store.clone())
        .serializer(MsgPackSerializer::default())
        .decode_serializer(JsonSerializer)
        .compression(ZstdCodec::new(3)?)
        .decode_compression(GzipCodec::default())
        .build()?;

    // Old key written by v1 decodes transparently with zero cache flush!
    let decoded_old: Option<Session> = v2_cache.get("session:101").await?;
    assert_eq!(decoded_old.as_ref(), Some(&old_session));
    println!(
        "v2 transparently decoded v1 key session:101 (user_id={})",
        old_session.user_id
    );

    // New writes immediately use MsgPack + Zstd
    let new_session = Session {
        user_id: 202,
        tenant: "acme".to_string(),
        permissions: vec!["admin".to_string()],
        notes: "migrated session payload ".repeat(16),
    };
    v2_cache
        .set("session:202", &new_session, Ttl::Persist)
        .await?;

    let v2_raw = v2_cache.inspect_raw("session:202").await?.unwrap();
    println!(
        "v2 wrote session:202 -> header={:?}, wire_len={} B",
        v2_raw.header?, v2_raw.raw_len
    );

    let decoded_new: Option<Session> = v2_cache.get("session:202").await?;
    assert_eq!(decoded_new.as_ref(), Some(&new_session));
    println!(
        "v2 decoded new key session:202 (user_id={})",
        new_session.user_id
    );

    Ok(())
}
