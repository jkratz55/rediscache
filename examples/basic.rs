//! Basic end-to-end example using a live Redis / Valkey / Dragonfly server.
//!
//! Run with:
//! ```bash
//! REDIS_URL=redis://127.0.0.1:6379 cargo run --example basic --all-features
//! ```

use std::collections::HashMap;
use std::time::Duration;

use rediscache::compression::ZstdCodec;
use rediscache::serializer::MsgPackSerializer;
use rediscache::{Cache, Ttl};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct User {
    id: u64,
    name: String,
    roles: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct AppSettings {
    dark_mode: bool,
    page_size: u32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let client = redis::Client::open(url)?;
    let conn = client.get_connection_manager().await?;

    let cache = Cache::builder(conn)
        .serializer(MsgPackSerializer::default())
        .compression(ZstdCodec::new(3)?.with_max_decoded_size(16 * 1024 * 1024))
        .min_compress_size(256)
        .key_prefix("example:basic:")
        .mget_batch_size(100)
        .build()?;

    // Store two distinct Rust types on the same unified Cache instance
    let user = User {
        id: 42,
        name: "Ada Lovelace".to_string(),
        roles: vec!["admin".to_string(), "engineer".to_string()],
    };
    let settings = AppSettings {
        dark_mode: true,
        page_size: 50,
    };

    cache.set("user:42", &user, Duration::from_secs(60)).await?;
    cache
        .set("settings:global", &settings, Ttl::Persist)
        .await?;

    let fetched_user: Option<User> = cache.get("user:42").await?;
    let fetched_settings: Option<AppSettings> = cache.get("settings:global").await?;
    println!("Fetched user: {fetched_user:?}");
    println!("Fetched settings: {fetched_settings:?}");

    // Conditional update preserving existing TTL (SET ... XX KEEPTTL)
    let updated_user = User {
        id: 42,
        name: "Ada".to_string(),
        roles: vec!["owner".to_string()],
    };
    let updated = cache
        .set_if_present("user:42", &updated_user, Ttl::Keep)
        .await?;
    println!("Updated existing key with KEEPTTL: {updated}");
    println!("Remaining TTL: {:?}", cache.ttl("user:42").await?);

    // Inspect raw 4-byte wire header without deserializing
    if let Some(raw) = cache.inspect_raw("user:42").await? {
        println!(
            "Raw entry: header={:?}, wire_len={} bytes, ttl={:?}",
            raw.header, raw.raw_len, raw.ttl
        );
    }

    // Batch write + batch read (map keys are returned unprefixed)
    cache
        .mset_with_ttl(
            [("counter:a", 10u64), ("counter:b", 20u64)],
            Duration::from_secs(60),
        )
        .await?;
    let counters: HashMap<String, u64> = cache
        .mget(&["counter:a", "counter:b", "counter:missing"])
        .await?;
    println!("Batch mget: {counters:?}");

    // Cleanup
    let removed = cache
        .delete_many(&["user:42", "settings:global", "counter:a", "counter:b"])
        .await?;
    println!("Cleaned up {removed} keys");

    Ok(())
}
