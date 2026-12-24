//! Low-level RESP backend abstraction for Redis, Valkey, Dragonfly, and test doubles.

#[cfg(any(test, feature = "test-utils"))]
pub mod memory;
#[cfg(feature = "tokio")]
pub mod redis_rs;

use std::future::Future;

use crate::error::BackendError;
use crate::ttl::RawTtl;

#[cfg(any(test, feature = "test-utils"))]
pub use self::memory::InMemoryBackend;

/// Conditional write mode for [`RedisBackend::set_bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetCondition {
    /// Unconditional `SET`.
    Always,
    /// Only set if the key does not exist (`SET ... NX`).
    IfAbsent,
    /// Only set if the key already exists (`SET ... XX`).
    IfPresent,
}

/// Low-level RESP byte command abstraction implemented for `redis-rs` connections
/// (`ConnectionManager`, `MultiplexedConnection`, `ClusterConnection`) and [`InMemoryBackend`].
pub trait RedisBackend: Clone + Send + Sync + 'static {
    /// Execute `GET key`.
    fn get_bytes(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, BackendError>> + Send;

    /// Execute `GETEX key [PX ms | PERSIST]`.
    fn get_ex_bytes(
        &self,
        key: &str,
        ttl: RawTtl,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, BackendError>> + Send;

    /// Execute `GETDEL key`.
    fn get_del_bytes(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, BackendError>> + Send;

    /// Execute `MGET keys...`, returning values aligned positionally with `keys`.
    fn mget_bytes(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<Vec<Option<Vec<u8>>>, BackendError>> + Send;

    /// Execute `SET key value [PX ms | KEEPTTL] [NX | XX]`.
    /// Returns `true` if the key was set/updated, `false` if skipped by `NX`/`XX`.
    fn set_bytes(
        &self,
        key: &str,
        value: &[u8],
        ttl: RawTtl,
        cond: SetCondition,
    ) -> impl Future<Output = Result<bool, BackendError>> + Send;

    /// Execute `MSET k1 v1 k2 v2 ...` (without TTL).
    fn mset_bytes(
        &self,
        entries: &[(String, Vec<u8>)],
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Execute pipelined `SET k v [PX ms]` commands for multiple entries with a shared TTL.
    fn mset_with_ttl_bytes(
        &self,
        entries: &[(String, Vec<u8>)],
        ttl: RawTtl,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Execute `DEL keys...`, returning the number of keys removed.
    fn del_keys(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<u64, BackendError>> + Send;

    /// Execute `EXISTS key`.
    fn exists_key(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<bool, BackendError>> + Send;

    /// Execute `PEXPIRE key ttl_ms`.
    fn pexpire_key(
        &self,
        key: &str,
        ttl_ms: u64,
    ) -> impl Future<Output = Result<bool, BackendError>> + Send;

    /// Execute `PERSIST key`.
    fn persist_key(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<bool, BackendError>> + Send;

    /// Execute `PTTL key`, returning `-2` (missing), `-1` (persistent), or remaining milliseconds.
    fn pttl_key(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<i64, BackendError>> + Send;
}
