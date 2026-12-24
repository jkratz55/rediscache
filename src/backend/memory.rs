//! Deterministic in-memory [`RedisBackend`] for unit tests without a live Redis server.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::backend::{RedisBackend, SetCondition};
use crate::error::BackendError;
use crate::ttl::RawTtl;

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

/// Thread-safe, cloneable in-memory implementation of [`RedisBackend`].
///
/// Uses [`tokio::time::Instant`] for expiration tracking so tests using
/// `tokio::time::pause()` and `tokio::time::advance()` can test TTL behavior
/// deterministically without sleeping.
#[derive(Debug, Clone, Default)]
pub struct InMemoryBackend {
    store: Arc<Mutex<HashMap<String, Entry>>>,
}

impl InMemoryBackend {
    /// Create an empty [`InMemoryBackend`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert raw bytes directly without any header (useful for testing corrupt/invalid payloads).
    pub fn insert_raw(&self, key: impl Into<String>, value: Vec<u8>) {
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        guard.insert(
            key.into(),
            Entry {
                value,
                expires_at: None,
            },
        );
    }

    /// Read raw stored bytes directly (useful for inspecting wire headers in tests).
    pub fn get_raw(&self, key: &str) -> Option<Vec<u8>> {
        let now = Instant::now();
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        evict_if_expired(&mut guard, key, now);
        guard.get(key).map(|e| e.value.clone())
    }

    /// Return the number of non-expired keys currently stored.
    pub fn len(&self) -> usize {
        let now = Instant::now();
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        guard.retain(|_, entry| !entry.is_expired(now));
        guard.len()
    }

    /// Returns `true` if there are no non-expired keys currently stored.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remove all stored entries.
    pub fn clear(&self) {
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        guard.clear();
    }
}

fn evict_if_expired(map: &mut HashMap<String, Entry>, key: &str, now: Instant) {
    if map.get(key).is_some_and(|e| e.is_expired(now)) {
        map.remove(key);
    }
}

impl RedisBackend for InMemoryBackend {
    async fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let now = Instant::now();
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        evict_if_expired(&mut guard, key, now);
        Ok(guard.get(key).map(|e| e.value.clone()))
    }

    async fn get_ex_bytes(&self, key: &str, ttl: RawTtl) -> Result<Option<Vec<u8>>, BackendError> {
        let now = Instant::now();
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        evict_if_expired(&mut guard, key, now);
        Ok(guard.contains_key(key))
    }

    async fn pexpire_key(&self, key: &str, ttl_ms: u64) -> Result<bool, BackendError> {
        let now = Instant::now();
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        evict_if_expired(&mut guard, key, now);
        let Some(entry) = guard.get_mut(key) else {
            return Ok(false);
        };
        entry.expires_at = Some(now + Duration::from_millis(ttl_ms));
        Ok(true)
    }

    async fn persist_key(&self, key: &str) -> Result<bool, BackendError> {
        let now = Instant::now();
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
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
        let mut guard = self.store.lock().expect("in-memory backend mutex poisoned");
        evict_if_expired(&mut guard, key, now);
        let Some(entry) = guard.get(key) else {
            return Ok(-2);
        };
        match entry.expires_at {
            None => Ok(-1),
            Some(exp) => {
                let remaining = exp.saturating_duration_since(now);
                Ok(remaining.as_millis() as i64)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn conformance_nx_xx_keepttl_getex_getdel_pttl_and_expiration() {
        let backend = InMemoryBackend::new();

        // Missing key PTTL == -2
        assert_eq!(backend.pttl_key("k1").await.unwrap(), -2);
        assert!(!backend.exists_key("k1").await.unwrap());

        // Set with NX succeeds first time, fails second time
        assert!(
            backend
                .set_bytes(
                    "k1",
                    b"v1",
                    RawTtl::DurationMs(10_000),
                    SetCondition::IfAbsent
                )
                .await
                .unwrap()
        );
        assert!(
            !backend
                .set_bytes(
                    "k1",
                    b"v2",
                    RawTtl::DurationMs(10_000),
                    SetCondition::IfAbsent
                )
                .await
                .unwrap()
        );
        assert_eq!(backend.get_bytes("k1").await.unwrap(), Some(b"v1".to_vec()));

        // Advance 3s and overwrite with XX + KEEPTTL
        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(
            backend
                .set_bytes("k1", b"v2", RawTtl::Keep, SetCondition::IfPresent)
                .await
                .unwrap()
        );
        assert_eq!(backend.get_bytes("k1").await.unwrap(), Some(b"v2".to_vec()));
        assert_eq!(backend.pttl_key("k1").await.unwrap(), 7_000);

        // XX on missing key returns false
        assert!(
            !backend
                .set_bytes("missing", b"x", RawTtl::Persist, SetCondition::IfPresent)
                .await
                .unwrap()
        );

        // GETEX updates TTL, then GETEX PERSIST clears TTL
        let got = backend
            .get_ex_bytes("k1", RawTtl::DurationMs(5_000))
            .await
            .unwrap();
        assert_eq!(got, Some(b"v2".to_vec()));
        assert_eq!(backend.pttl_key("k1").await.unwrap(), 5_000);

        let got = backend.get_ex_bytes("k1", RawTtl::Persist).await.unwrap();
        assert_eq!(got, Some(b"v2".to_vec()));
        assert_eq!(backend.pttl_key("k1").await.unwrap(), -1);
        assert!(!backend.persist_key("k1").await.unwrap()); // already persistent

        // PEXPIRE then PERSIST
        assert!(backend.pexpire_key("k1", 2_000).await.unwrap());
        assert_eq!(backend.pttl_key("k1").await.unwrap(), 2_000);
        assert!(backend.persist_key("k1").await.unwrap());
        assert_eq!(backend.pttl_key("k1").await.unwrap(), -1);

        // GETDEL returns value and removes key
        assert_eq!(
            backend.get_del_bytes("k1").await.unwrap(),
            Some(b"v2".to_vec())
        );
        assert_eq!(backend.get_bytes("k1").await.unwrap(), None);
        assert_eq!(backend.pttl_key("k1").await.unwrap(), -2);

        // Expiration with paused clock
        backend
            .mset_with_ttl_bytes(
                &[
                    ("e1".to_string(), b"a".to_vec()),
                    ("e2".to_string(), b"b".to_vec()),
                ],
                RawTtl::DurationMs(1_500),
            )
            .await
            .unwrap();
        tokio::time::advance(Duration::from_millis(1_500)).await;
        assert_eq!(
            backend
                .mget_bytes(&["e1".to_string(), "e2".to_string()])
                .await
                .unwrap(),
            vec![None, None]
        );
        assert_eq!(
            backend
                .del_keys(&["e1".to_string(), "e2".to_string()])
                .await
                .unwrap(),
            0
        );
    }
}
