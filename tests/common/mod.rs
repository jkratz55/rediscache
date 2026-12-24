//! Shared in-memory backend helper for integration tests.

#![allow(dead_code)]

#[cfg(feature = "test-utils")]
pub use rediscache::backend::InMemoryBackend as TestBackend;

#[cfg(not(feature = "test-utils"))]
mod local {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use rediscache::{BackendError, RawTtl, RedisBackend, SetCondition};
    use tokio::time::Instant;

    #[derive(Debug, Clone)]
    struct Entry {
        value: Vec<u8>,
        expires_at: Option<Instant>,
    }

    impl Entry {
        fn is_expired(&self, now: Instant) -> bool {
            self.expires_at.is_some_and(|exp| now >= exp)
        }
    }

    #[derive(Debug, Clone, Default)]
    pub struct TestBackend {
        store: Arc<Mutex<HashMap<String, Entry>>>,
    }

    impl TestBackend {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn insert_raw(&self, key: impl Into<String>, value: Vec<u8>) {
            let mut guard = self.store.lock().unwrap();
            guard.insert(
                key.into(),
                Entry {
                    value,
                    expires_at: None,
                },
            );
        }

        pub fn get_raw(&self, key: &str) -> Option<Vec<u8>> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            guard.get(key).map(|e| e.value.clone())
        }
    }

    fn evict_if_expired(map: &mut HashMap<String, Entry>, key: &str, now: Instant) {
        if map.get(key).is_some_and(|e| e.is_expired(now)) {
            map.remove(key);
        }
    }

    impl RedisBackend for TestBackend {
        async fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            Ok(guard.get(key).map(|e| e.value.clone()))
        }

        async fn get_ex_bytes(
            &self,
            key: &str,
            ttl: RawTtl,
        ) -> Result<Option<Vec<u8>>, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            let Some(entry) = guard.get_mut(key) else {
                return Ok(None);
            };
            match ttl {
                RawTtl::DurationMs(ms) => {
                    entry.expires_at = Some(now + Duration::from_millis(ms));
                }
                RawTtl::Persist => {
                    entry.expires_at = None;
                }
                RawTtl::Keep => {
                    return Err(BackendError::message("GETEX does not support KEEPTTL"));
                }
            }
            Ok(Some(entry.value.clone()))
        }

        async fn get_del_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            let Some(entry) = guard.remove(key) else {
                return Ok(None);
            };
            if entry.is_expired(now) {
                return Ok(None);
            }
            Ok(Some(entry.value))
        }

        async fn mget_bytes(&self, keys: &[String]) -> Result<Vec<Option<Vec<u8>>>, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                evict_if_expired(&mut guard, key, now);
                out.push(guard.get(key).map(|e| e.value.clone()));
            }
            Ok(out)
        }

        async fn set_bytes(
            &self,
            key: &str,
            value: &[u8],
            ttl: RawTtl,
            cond: SetCondition,
        ) -> Result<bool, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            let exists = guard.contains_key(key);

            match cond {
                SetCondition::Always => {}
                SetCondition::IfAbsent if exists => return Ok(false),
                SetCondition::IfAbsent => {}
                SetCondition::IfPresent if !exists => return Ok(false),
                SetCondition::IfPresent => {}
            }

            let expires_at = match ttl {
                RawTtl::DurationMs(ms) => Some(now + Duration::from_millis(ms)),
                RawTtl::Persist => None,
                RawTtl::Keep => guard.get(key).and_then(|e| e.expires_at),
            };

            guard.insert(
                key.to_string(),
                Entry {
                    value: value.to_vec(),
                    expires_at,
                },
            );
            Ok(true)
        }

        async fn mset_bytes(&self, entries: &[(String, Vec<u8>)]) -> Result<(), BackendError> {
            let mut guard = self.store.lock().unwrap();
            for (k, v) in entries {
                guard.insert(
                    k.clone(),
                    Entry {
                        value: v.clone(),
                        expires_at: None,
                    },
                );
            }
            Ok(())
        }

        async fn mset_with_ttl_bytes(
            &self,
            entries: &[(String, Vec<u8>)],
            ttl: RawTtl,
        ) -> Result<(), BackendError> {
            let now = Instant::now();
            let expires_at = match ttl {
                RawTtl::DurationMs(ms) => Some(now + Duration::from_millis(ms)),
                RawTtl::Persist => None,
                RawTtl::Keep => {
                    return Err(BackendError::message(
                        "mset_with_ttl does not support KEEPTTL",
                    ));
                }
            };
            let mut guard = self.store.lock().unwrap();
            for (k, v) in entries {
                guard.insert(
                    k.clone(),
                    Entry {
                        value: v.clone(),
                        expires_at,
                    },
                );
            }
            Ok(())
        }

        async fn del_keys(&self, keys: &[String]) -> Result<u64, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            let mut removed = 0u64;
            for key in keys {
                if let Some(entry) = guard.remove(key)
                    && !entry.is_expired(now)
                {
                    removed += 1;
                }
            }
            Ok(removed)
        }

        async fn exists_key(&self, key: &str) -> Result<bool, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            Ok(guard.contains_key(key))
        }

        async fn pexpire_key(&self, key: &str, ttl_ms: u64) -> Result<bool, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            let Some(entry) = guard.get_mut(key) else {
                return Ok(false);
            };
            entry.expires_at = Some(now + Duration::from_millis(ttl_ms));
            Ok(true)
        }

        async fn persist_key(&self, key: &str) -> Result<bool, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            let Some(entry) = guard.get_mut(key) else {
                return Ok(false);
            };
            if entry.expires_at.is_some() {
                entry.expires_at = None;
                Ok(true)
            } else {
                Ok(false)
            }
        }

        async fn pttl_key(&self, key: &str) -> Result<i64, BackendError> {
            let now = Instant::now();
            let mut guard = self.store.lock().unwrap();
            evict_if_expired(&mut guard, key, now);
            let Some(entry) = guard.get(key) else {
                return Ok(-2);
            };
            match entry.expires_at {
                None => Ok(-1),
                Some(exp) => Ok(exp.saturating_duration_since(now).as_millis() as i64),
            }
        }
    }
}

#[cfg(not(feature = "test-utils"))]
pub use local::TestBackend;
