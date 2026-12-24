//! End-to-end unit tests for `Cache<B>` and `CacheBuilder<B>` on an in-memory backend.

mod common;

#[cfg(any(feature = "msgpack", feature = "json"))]
use std::collections::HashMap;
#[cfg(any(feature = "msgpack", feature = "json"))]
use std::sync::Arc;
#[cfg(any(feature = "msgpack", feature = "json"))]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(any(feature = "msgpack", feature = "json"))]
use std::time::Duration;

use common::TestBackend;
#[cfg(any(feature = "msgpack", all(feature = "json", feature = "zstd")))]
use rediscache::CodecId;
#[cfg(feature = "msgpack")]
use rediscache::CompressionError;
#[cfg(feature = "custom-serializers")]
use rediscache::SerializerId;
#[cfg(feature = "msgpack")]
use rediscache::compression::{CompressionCodec, CustomCodec};
#[cfg(any(feature = "msgpack", feature = "json"))]
use rediscache::{
    BackendError, Error, Header, HeaderError, RawTtl, RedisBackend, SetCondition, Ttl, TtlStatus,
};
use rediscache::{BuildError, Cache};
#[cfg(any(feature = "msgpack", feature = "json"))]
use serde::{Deserialize, Serialize};

#[cfg(any(feature = "msgpack", feature = "json"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct User {
    id: u64,
    name: String,
    roles: Vec<String>,
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct AppSettings {
    dark_mode: bool,
    max_items: u32,
}

#[cfg(any(feature = "msgpack", feature = "json"))]
fn default_test_cache(backend: TestBackend) -> Cache<TestBackend> {
    #[cfg(feature = "msgpack")]
    {
        Cache::new(backend).expect("default cache should build")
    }
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    {
        Cache::builder(backend)
            .serializer(rediscache::serializer::JsonSerializer)
            .build()
            .expect("json cache should build")
    }
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[test]
fn cache_is_clone_send_sync_and_debug() {
    fn assert_traits<T: Clone + Send + Sync + std::fmt::Debug>() {}
    assert_traits::<Cache<TestBackend>>();

    let builder = Cache::builder(TestBackend::new());
    assert!(format!("{builder:?}").contains("CacheBuilder"));
    let cache = default_test_cache(TestBackend::new());
    assert!(format!("{cache:?}").contains("Cache"));
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[tokio::test(start_paused = true)]
async fn unified_cache_handles_multiple_types_and_all_operations() {
    let backend = TestBackend::new();
    let cache = default_test_cache(backend.clone());

    let user = User {
        id: 42,
        name: "Ada".to_string(),
        roles: vec!["admin".to_string(), "dev".to_string()],
    };
    let settings = AppSettings {
        dark_mode: true,
        max_items: 100,
    };

    // Miss returns Ok(None)
    assert_eq!(cache.get::<User>("user:42").await.unwrap(), None);
    assert!(!cache.exists("user:42").await.unwrap());
    assert_eq!(cache.ttl("user:42").await.unwrap(), TtlStatus::Missing);

    // Store two distinct Rust types on the same Cache instance
    cache
        .set("user:42", &user, Duration::from_secs(60))
        .await
        .unwrap();
    cache
        .set("settings:global", &settings, Ttl::Persist)
        .await
        .unwrap();

    assert_eq!(
        cache.get::<User>("user:42").await.unwrap(),
        Some(user.clone())
    );
    assert_eq!(
        cache.get::<AppSettings>("settings:global").await.unwrap(),
        Some(settings.clone())
    );
    assert!(cache.exists("user:42").await.unwrap());
    assert_eq!(
        cache.ttl("user:42").await.unwrap(),
        TtlStatus::ExpiresIn(Duration::from_secs(60))
    );
    assert_eq!(
        cache.ttl("settings:global").await.unwrap(),
        TtlStatus::Persistent
    );

    // set_if_absent (NX) and set_if_present (XX) + KEEPTTL
    assert!(
        !cache
            .set_if_absent("user:42", &user, Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert!(
        cache
            .set_if_absent("user:99", &user, Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert!(
        !cache
            .set_if_present("nonexistent", &user, Ttl::Persist)
            .await
            .unwrap()
    );

    tokio::time::advance(Duration::from_secs(15)).await;
    let updated_user = User {
        id: 42,
        name: "Ada Lovelace".to_string(),
        roles: vec!["owner".to_string()],
    };
    assert!(
        cache
            .set_if_present("user:42", &updated_user, Ttl::Keep)
            .await
            .unwrap()
    );
    assert_eq!(
        cache.ttl("user:42").await.unwrap(),
        TtlStatus::ExpiresIn(Duration::from_secs(45))
    );

    // get_and_expire
    let got = cache
        .get_and_expire::<User>("user:42", Duration::from_secs(120))
        .await
        .unwrap();
    assert_eq!(got, Some(updated_user.clone()));
    assert_eq!(
        cache.ttl("user:42").await.unwrap(),
        TtlStatus::ExpiresIn(Duration::from_secs(120))
    );
    assert!(matches!(
        cache.get_and_expire::<User>("user:42", Ttl::Keep).await,
        Err(Error::InvalidTtl(_))
    ));
    let got = cache
        .get_and_expire::<User>("user:42", Ttl::Persist)
        .await
        .unwrap();
    assert_eq!(got, Some(updated_user.clone()));
    assert_eq!(cache.ttl("user:42").await.unwrap(), TtlStatus::Persistent);

    // expire & persist
    assert!(
        cache
            .expire("user:42", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert_eq!(
        cache.ttl("user:42").await.unwrap(),
        TtlStatus::ExpiresIn(Duration::from_secs(30))
    );
    assert!(matches!(
        cache.expire("user:42", Duration::ZERO).await,
        Err(Error::InvalidTtl(_))
    ));
    assert!(cache.persist("user:42").await.unwrap());
    assert!(!cache.persist("user:42").await.unwrap());

    // get_del
    let removed = cache.get_del::<User>("user:42").await.unwrap();
    assert_eq!(removed, Some(updated_user));
    assert_eq!(cache.get::<User>("user:42").await.unwrap(), None);

    // mset / mget / mget_ordered / mset_with_ttl / delete / delete_many
    let mut batch = HashMap::new();
    batch.insert("k1", 10u32);
    batch.insert("k2", 20u32);
    cache.mset(&batch).await.unwrap();

    let fetched: HashMap<String, u32> = cache.mget(["k1", "k2", "k3"]).await.unwrap();
    assert_eq!(fetched.len(), 2);
    assert_eq!(fetched.get("k1"), Some(&10));
    assert_eq!(fetched.get("k2"), Some(&20));

    let ordered: Vec<Option<u32>> = cache.mget_ordered(["k2", "k3", "k1"]).await.unwrap();
    assert_eq!(ordered, vec![Some(20), None, Some(10)]);

    // Also works with slices, Vec<String>, and lazy iterators
    let key_vec = vec!["k1".to_string(), "k2".to_string()];
    assert_eq!(cache.mget::<u32>(&key_vec).await.unwrap().len(), 2);
    assert_eq!(
        cache
            .mget_ordered::<u32>((1..=3).map(|i| format!("k{i}")))
            .await
            .unwrap(),
        vec![Some(10), Some(20), None]
    );

    // Empty iterables skip backend cleanly
    assert!(
        cache
            .mget::<u32>(std::iter::empty::<&str>())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        cache
            .mget_ordered::<u32>([] as [&str; 0])
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(cache.delete_many([] as [&str; 0]).await.unwrap(), 0);

    // mset_with_ttl
    assert!(matches!(
        cache.mset_with_ttl([("t1", 1u32)], Ttl::Keep).await,
        Err(Error::InvalidTtl(_))
    ));
    cache
        .mset_with_ttl([("t1", 1u32), ("t2", 2u32)], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(
        cache.ttl("t1").await.unwrap(),
        TtlStatus::ExpiresIn(Duration::from_secs(5))
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(cache.get::<u32>("t1").await.unwrap(), None);

    // delete & delete_many (arrays and lazy iterators)
    assert!(cache.delete("k1").await.unwrap());
    assert!(!cache.delete("k1").await.unwrap());
    assert_eq!(
        cache
            .delete_many(["k1", "k2", "missing"].into_iter())
            .await
            .unwrap(),
        1
    );
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[tokio::test]
async fn key_prefix_isolates_keys_and_mget_returns_unprefixed_keys() {
    let backend = TestBackend::new();
    let builder = Cache::builder(backend.clone()).key_prefix("svc:v1:");
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    let cache = builder.build().unwrap();

    cache.set("a", &1u32, Ttl::Persist).await.unwrap();
    cache.set("b", &2u32, Ttl::Persist).await.unwrap();

    // Backend stores prefixed keys
    assert!(backend.get_raw("svc:v1:a").is_some());
    assert!(backend.get_raw("a").is_none());

    // mget returns unprefixed caller keys
    let map: HashMap<String, u32> = cache.mget(&["a", "b", "c"]).await.unwrap();
    assert_eq!(map.len(), 2);
    assert_eq!(map.get("a"), Some(&1));
    assert_eq!(map.get("b"), Some(&2));
    assert!(!map.contains_key("svc:v1:a"));
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[tokio::test]
async fn mget_batch_size_chunks_requests() {
    #[derive(Clone)]
    struct CountingBackend {
        inner: TestBackend,
        mget_calls: Arc<AtomicUsize>,
    }

    impl RedisBackend for CountingBackend {
        async fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            self.inner.get_bytes(key).await
        }
        async fn get_ex_bytes(
            &self,
            key: &str,
            ttl: RawTtl,
        ) -> Result<Option<Vec<u8>>, BackendError> {
            self.inner.get_ex_bytes(key, ttl).await
        }
        async fn get_del_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            self.inner.get_del_bytes(key).await
        }
        async fn mget_bytes(&self, keys: &[String]) -> Result<Vec<Option<Vec<u8>>>, BackendError> {
            self.mget_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.mget_bytes(keys).await
        }
        async fn set_bytes(
            &self,
            key: &str,
            value: &[u8],
            ttl: RawTtl,
            cond: SetCondition,
        ) -> Result<bool, BackendError> {
            self.inner.set_bytes(key, value, ttl, cond).await
        }
        async fn mset_bytes(&self, entries: &[(String, Vec<u8>)]) -> Result<(), BackendError> {
            self.inner.mset_bytes(entries).await
        }
        async fn mset_with_ttl_bytes(
            &self,
            entries: &[(String, Vec<u8>)],
            ttl: RawTtl,
        ) -> Result<(), BackendError> {
            self.inner.mset_with_ttl_bytes(entries, ttl).await
        }
        async fn del_keys(&self, keys: &[String]) -> Result<u64, BackendError> {
            self.inner.del_keys(keys).await
        }
        async fn exists_key(&self, key: &str) -> Result<bool, BackendError> {
            self.inner.exists_key(key).await
        }
        async fn pexpire_key(&self, key: &str, ttl_ms: u64) -> Result<bool, BackendError> {
            self.inner.pexpire_key(key, ttl_ms).await
        }
        async fn persist_key(&self, key: &str) -> Result<bool, BackendError> {
            self.inner.persist_key(key).await
        }
        async fn pttl_key(&self, key: &str) -> Result<i64, BackendError> {
            self.inner.pttl_key(key).await
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend {
        inner: TestBackend::new(),
        mget_calls: calls.clone(),
    };
    let builder = Cache::builder(backend).mget_batch_size(2);
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    let cache = builder.build().unwrap();

    cache
        .mset([("k1", 1u32), ("k2", 2), ("k3", 3), ("k4", 4), ("k5", 5)])
        .await
        .unwrap();

    let out: Vec<Option<u32>> = cache
        .mget_ordered(&["k1", "k2", "k3", "k4", "k5"])
        .await
        .unwrap();
    assert_eq!(out, vec![Some(1), Some(2), Some(3), Some(4), Some(5)]);
    assert_eq!(calls.load(Ordering::SeqCst), 3); // chunks: 2 + 2 + 1
}

#[cfg(all(any(feature = "msgpack", feature = "json"), feature = "zstd"))]
#[tokio::test]
async fn min_compress_size_and_blocking_threshold_behavior() {
    use rediscache::compression::ZstdCodec;

    let backend = TestBackend::new();
    let builder = Cache::builder(backend.clone())
        .compression(ZstdCodec::default())
        .min_compress_size(256);
    #[cfg(feature = "tokio")]
    let builder = builder.blocking_threshold(512);
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    let cache = builder.build().unwrap();

    // Small payload below 256 bytes -> stored with CodecId::NONE
    let small = "hello".to_string();
    cache.set("small", &small, Ttl::Persist).await.unwrap();
    let small_raw = cache.inspect_raw("small").await.unwrap().unwrap();
    assert_eq!(small_raw.header.unwrap().codec_id, CodecId::NONE);
    assert_eq!(cache.get::<String>("small").await.unwrap(), Some(small));

    // Large payload above 512 bytes -> compressed with CodecId::ZSTD (and offloaded when tokio enabled)
    let large = "A".repeat(4096);
    cache.set("large", &large, Ttl::Persist).await.unwrap();
    let large_raw = cache.inspect_raw("large").await.unwrap().unwrap();
    assert_eq!(large_raw.header.unwrap().codec_id, CodecId::ZSTD);
    assert!(large_raw.raw_len < 500);
    assert_eq!(cache.get::<String>("large").await.unwrap(), Some(large));
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[tokio::test]
async fn strict_header_errors_and_inspect_raw() {
    let backend = TestBackend::new();
    let cache = default_test_cache(backend.clone());

    // Missing key inspect_raw -> None
    assert!(cache.inspect_raw("missing").await.unwrap().is_none());

    // Invalid header (plain JSON without 4-byte header)
    backend.insert_raw("legacy", b"{\"id\":1}".to_vec());
    let err = cache.get::<User>("legacy").await.unwrap_err();
    assert!(err.is_invalid_header());
    assert!(matches!(err, Error::Header(HeaderError::Invalid)));

    let entry = cache.inspect_raw("legacy").await.unwrap().unwrap();
    assert_eq!(entry.header, Err(HeaderError::Invalid));
    assert_eq!(entry.raw_len, 8);
    assert_eq!(entry.ttl, TtlStatus::Persistent);

    // Unsupported header version
    backend.insert_raw("v99", vec![Header::MAGIC, 99, 1, 0, 0x01]);
    let err = cache.get::<User>("v99").await.unwrap_err();
    assert!(err.is_unsupported_format());
    assert!(matches!(
        err,
        Error::Header(HeaderError::UnsupportedVersion(99))
    ));

    let entry = cache.inspect_raw("v99").await.unwrap().unwrap();
    assert_eq!(entry.header, Err(HeaderError::UnsupportedVersion(99)));
}

#[test]
fn builder_validation_rejects_invalid_configs() {
    let backend = TestBackend::new();

    // Zero batch size
    assert!(matches!(
        Cache::builder(backend.clone()).mget_batch_size(0).build(),
        Err(BuildError::InvalidBatchSize)
    ));

    // Invalid custom codec ID (< 128)
    #[cfg(feature = "msgpack")]
    {
        struct BadCodec;
        impl CompressionCodec for BadCodec {
            fn codec_id(&self) -> CodecId {
                CodecId::from_raw(42)
            }
            fn name(&self) -> &'static str {
                "bad"
            }
            fn compress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
                Ok(input.to_vec())
            }
            fn decompress(&self, input: &[u8]) -> Result<Vec<u8>, CompressionError> {
                Ok(input.to_vec())
            }
        }

        assert!(matches!(
            Cache::builder(backend.clone())
                .compression(BadCodec)
                .build(),
            Err(BuildError::InvalidCustomCodecId(42))
        ));

        // Duplicate codec ID
        let c1 = CustomCodec::new(
            CodecId::custom(201).unwrap(),
            "c1",
            |b| Ok(b.to_vec()),
            |b| Ok(b.to_vec()),
        );
        let c2 = CustomCodec::new(
            CodecId::custom(201).unwrap(),
            "c2",
            |b| Ok(b.to_vec()),
            |b| Ok(b.to_vec()),
        );
        assert!(matches!(
            Cache::builder(backend.clone())
                .compression(c1)
                .decode_compression(c2)
                .build(),
            Err(BuildError::DuplicateCodecId(201))
        ));
    }

    // Duplicate serializer ID
    #[cfg(feature = "json")]
    assert!(matches!(
        Cache::builder(backend.clone())
            .serializer(rediscache::serializer::JsonSerializer)
            .decode_serializer(rediscache::serializer::JsonSerializer)
            .build(),
        Err(BuildError::DuplicateSerializerId(2))
    ));

    // Missing serializer when msgpack feature is disabled
    #[cfg(not(feature = "msgpack"))]
    assert!(matches!(
        Cache::builder(backend.clone()).build(),
        Err(BuildError::NoSerializerConfigured)
    ));

    // Custom serializer with invalid ID (< 128)
    #[cfg(feature = "custom-serializers")]
    {
        struct BadSer;
        impl rediscache::serializer::CustomSerializer for BadSer {
            fn format_id(&self) -> SerializerId {
                SerializerId::from_raw(50)
            }
            fn name(&self) -> &'static str {
                "bad-ser"
            }
            fn serialize_erased(
                &self,
                _: &dyn erased_serde::Serialize,
            ) -> Result<Vec<u8>, rediscache::BoxError> {
                Ok(Vec::new())
            }
            fn deserialize_erased<'de>(
                &self,
                _: &'de [u8],
                _: &mut dyn FnMut(
                    &mut dyn erased_serde::Deserializer<'de>,
                ) -> Result<(), erased_serde::Error>,
            ) -> Result<(), rediscache::BoxError> {
                Ok(())
            }
        }

        assert!(matches!(
            Cache::builder(backend).custom_serializer(BadSer).build(),
            Err(BuildError::InvalidCustomSerializerId(50))
        ));
    }
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[tokio::test]
async fn set_methods_accept_unsized_str_and_slices() {
    let cache = default_test_cache(TestBackend::new());

    cache.set("greeting", "hello", Ttl::Persist).await.unwrap();
    assert_eq!(
        cache.get::<String>("greeting").await.unwrap().as_deref(),
        Some("hello")
    );

    assert!(
        !cache
            .set_if_absent("greeting", "ignored", Ttl::Persist)
            .await
            .unwrap()
    );
    assert!(
        cache
            .set_if_absent("new_str", "created", Ttl::Persist)
            .await
            .unwrap()
    );
    assert!(
        cache
            .set_if_present("greeting", "updated", Ttl::Persist)
            .await
            .unwrap()
    );
    assert_eq!(
        cache.get::<String>("greeting").await.unwrap().as_deref(),
        Some("updated")
    );
    assert_eq!(
        cache.get::<String>("new_str").await.unwrap().as_deref(),
        Some("created")
    );

    let nums: &[u32] = &[1, 2, 3];
    cache.set("nums", nums, Ttl::Persist).await.unwrap();
    assert_eq!(
        cache.get::<Vec<u32>>("nums").await.unwrap(),
        Some(vec![1, 2, 3])
    );
}

#[cfg(any(feature = "msgpack", feature = "json"))]
#[tokio::test]
async fn batch_methods_with_mapped_iterators_work_inside_tokio_spawn() {
    let cache = default_test_cache(TestBackend::new());

    tokio::spawn(async move {
        let ks = ["a".to_string(), "b".to_string()];

        cache.mset(ks.iter().map(|k| (k, 1u32))).await.unwrap();
        let fetched = cache
            .mget::<u32>(ks.iter().map(|k| k.as_str()))
            .await
            .unwrap();
        assert_eq!(fetched.len(), 2);
        assert_eq!(fetched.get("a"), Some(&1));
        assert_eq!(fetched.get("b"), Some(&1));

        cache
            .mset_with_ttl(ks.iter().map(|k| (k, 2u32)), Duration::from_secs(60))
            .await
            .unwrap();
        let ordered = cache
            .mget_ordered::<u32>(ks.iter().map(|k| k.as_str()))
            .await
            .unwrap();
        assert_eq!(ordered, vec![Some(2), Some(2)]);

        let removed = cache
            .delete_many(ks.iter().map(|k| k.as_str()))
            .await
            .unwrap();
        assert_eq!(removed, 2);
    })
    .await
    .unwrap();
}
