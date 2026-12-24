//! Live integration tests against Redis 7+ / Valkey 8+ / Dragonfly.
//!
//! Run manually with:
//! ```bash
//! REDIS_URL=redis://127.0.0.1:6379 cargo test --all-features --test redis_integration -- --ignored
//! ```

#![cfg(all(feature = "tokio", any(feature = "msgpack", feature = "json")))]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rediscache::{Cache, Ttl, TtlStatus};
use serde::{Deserialize, Serialize};

static PREFIX_SEQ: AtomicU64 = AtomicU64::new(0);

fn redis_url() -> String {
    std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string())
}

fn unique_prefix(test_name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = PREFIX_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("rediscache:it:{test_name}:{nanos}:{seq}:")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Profile {
    id: u64,
    username: String,
    bio: String,
}

#[tokio::test]
#[ignore = "requires REDIS_URL (Redis 7+ / Valkey / Dragonfly)"]
async fn live_connection_manager_crud_ttl_getex_getdel_and_batch() {
    let client = redis::Client::open(redis_url()).expect("valid REDIS_URL");
    let conn = client
        .get_connection_manager()
        .await
        .expect("connect to Redis/Valkey/Dragonfly");

    let prefix = unique_prefix("conn_mgr");
    let builder = Cache::builder(conn)
        .key_prefix(prefix)
        .mget_batch_size(2);
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    #[cfg(feature = "zstd")]
    let builder = builder
        .compression(rediscache::compression::ZstdCodec::default())
        .min_compress_size(64);
    let cache = builder.build().unwrap();

    let keys = ["u1", "u2", "b1", "b2", "b3", "t1", "t2"];
    // Ensure clean slate
    let _ = cache.delete_many(&keys).await;

    let p1 = Profile {
        id: 1,
        username: "alice".to_string(),
        bio: "distributed systems engineer ".repeat(10),
    };
    let p2 = Profile {
        id: 2,
        username: "bob".to_string(),
        bio: "short".to_string(),
    };

    // SET with PX TTL + GET
    cache
        .set("u1", &p1, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(cache.get::<Profile>("u1").await.unwrap(), Some(p1.clone()));
    assert!(cache.exists("u1").await.unwrap());
    assert!(matches!(
        cache.ttl("u1").await.unwrap(),
        TtlStatus::ExpiresIn(d) if d > Duration::ZERO && d <= Duration::from_secs(30)
    ));

    // NX / XX + KEEPTTL
    assert!(
        !cache
            .set_if_absent("u1", &p2, Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert!(
        cache
            .set_if_absent("u2", &p2, Duration::from_secs(20))
            .await
            .unwrap()
    );
    assert!(
        cache
            .set_if_present("u1", &p2, Ttl::Keep)
            .await
            .unwrap()
    );
    assert!(matches!(
        cache.ttl("u1").await.unwrap(),
        TtlStatus::ExpiresIn(d) if d > Duration::ZERO && d <= Duration::from_secs(30)
    ));

    // GETEX (new TTL, then PERSIST)
    let got = cache
        .get_and_expire::<Profile>("u1", Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(got, Some(p2.clone()));
    assert!(matches!(
        cache.ttl("u1").await.unwrap(),
        TtlStatus::ExpiresIn(d) if d > Duration::from_secs(30) && d <= Duration::from_secs(60)
    ));

    let got = cache
        .get_and_expire::<Profile>("u1", Ttl::Persist)
        .await
        .unwrap();
    assert_eq!(got, Some(p2.clone()));
    assert_eq!(cache.ttl("u1").await.unwrap(), TtlStatus::Persistent);

    // PEXPIRE & PERSIST
    assert!(cache.expire("u1", Duration::from_secs(15)).await.unwrap());
    assert!(cache.persist("u1").await.unwrap());
    assert_eq!(cache.ttl("u1").await.unwrap(), TtlStatus::Persistent);

    // GETDEL
    assert_eq!(
        cache.get_del::<Profile>("u1").await.unwrap(),
        Some(p2.clone())
    );
    assert_eq!(cache.ttl("u1").await.unwrap(), TtlStatus::Missing);

    // MSET, MGET (batched), MGET_ORDERED
    cache
        .mset([("b1", 100u64), ("b2", 200), ("b3", 300)])
        .await
        .unwrap();
    let map: HashMap<String, u64> = cache.mget(&["b1", "b2", "b3", "missing"]).await.unwrap();
    assert_eq!(map.len(), 3);
    assert_eq!(map.get("b2"), Some(&200));
    let ordered: Vec<Option<u64>> = cache
        .mget_ordered(&["b3", "missing", "b1"])
        .await
        .unwrap();
    assert_eq!(ordered, vec![Some(300), None, Some(100)]);

    // Pipelined MSET with TTL
    cache
        .mset_with_ttl([("t1", "alpha"), ("t2", "beta")], Duration::from_secs(30))
        .await
        .unwrap();
    assert!(matches!(
        cache.ttl("t1").await.unwrap(),
        TtlStatus::ExpiresIn(d) if d > Duration::ZERO && d <= Duration::from_secs(30)
    ));

    // inspect_raw
    let raw = cache.inspect_raw("u2").await.unwrap().unwrap();
    assert!(raw.header.is_ok());
    assert!(raw.raw_len >= 4);

    // Cleanup
    let removed = cache.delete_many(&keys).await.unwrap();
    assert!(removed >= 6);
}

#[tokio::test]
#[ignore = "requires REDIS_URL (Redis 7+ / Valkey / Dragonfly)"]
async fn live_multiplexed_connection_smoke_test() {
    let client = redis::Client::open(redis_url()).expect("valid REDIS_URL");
    let conn = client
        .get_multiplexed_async_connection()
        .await
        .expect("connect multiplexed");

    let builder = Cache::builder(conn).key_prefix(unique_prefix("mux"));
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    let cache = builder.build().unwrap();

    cache
        .set("hello", &"world".to_string(), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        cache.get::<String>("hello").await.unwrap(),
        Some("world".to_string())
    );
    assert!(cache.delete("hello").await.unwrap());
}
