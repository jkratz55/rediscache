//! `redis-rs` implementations of [`RedisBackend`] for standalone and cluster connections.

use redis::aio::{ConnectionLike, ConnectionManager, MultiplexedConnection};

use crate::backend::{RedisBackend, SetCondition};
use crate::error::BackendError;
use crate::ttl::RawTtl;

fn build_set_cmd(key: &str, value: &[u8], ttl: RawTtl, cond: SetCondition) -> redis::Cmd {
    let mut cmd = redis::cmd("SET");
    cmd.arg(key).arg(value);
    match ttl {
        RawTtl::DurationMs(ms) => {
            cmd.arg("PX").arg(ms);
        }
        RawTtl::Persist => {}
        RawTtl::Keep => {
            cmd.arg("KEEPTTL");
        }
    }
    match cond {
        SetCondition::Always => {}
        SetCondition::IfAbsent => {
            cmd.arg("NX");
        }
        SetCondition::IfPresent => {
            cmd.arg("XX");
        }
    }
    cmd
}

fn build_getex_cmd(key: &str, ttl: RawTtl) -> Result<redis::Cmd, BackendError> {
    let mut cmd = redis::cmd("GETEX");
    cmd.arg(key);
    match ttl {
        RawTtl::DurationMs(ms) => {
            cmd.arg("PX").arg(ms);
        }
        RawTtl::Persist => {
            cmd.arg("PERSIST");
        }
        RawTtl::Keep => {
            return Err(BackendError::message("GETEX does not support KEEPTTL"));
        }
    }
    Ok(cmd)
}

async fn single_node_get<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
) -> Result<Option<Vec<u8>>, BackendError> {
    Ok(redis::cmd("GET").arg(key).query_async(conn).await?)
}

async fn single_node_get_ex<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
    ttl: RawTtl,
) -> Result<Option<Vec<u8>>, BackendError> {
    let cmd = build_getex_cmd(key, ttl)?;
    Ok(cmd.query_async(conn).await?)
}

async fn single_node_get_del<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
) -> Result<Option<Vec<u8>>, BackendError> {
    Ok(redis::cmd("GETDEL").arg(key).query_async(conn).await?)
}

async fn single_node_mget<C: ConnectionLike>(
    conn: &mut C,
    keys: &[String],
) -> Result<Vec<Option<Vec<u8>>>, BackendError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    Ok(redis::cmd("MGET").arg(keys).query_async(conn).await?)
}

async fn single_node_set<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
    value: &[u8],
    ttl: RawTtl,
    cond: SetCondition,
) -> Result<bool, BackendError> {
    let res: Option<String> = build_set_cmd(key, value, ttl, cond)
        .query_async(conn)
        .await?;
    Ok(res.is_some())
}

async fn single_node_mset<C: ConnectionLike>(
    conn: &mut C,
    entries: &[(String, Vec<u8>)],
) -> Result<(), BackendError> {
    if entries.is_empty() {
        return Ok(());
    }
    let mut cmd = redis::cmd("MSET");
    for (k, v) in entries {
        cmd.arg(k).arg(v.as_slice());
    }
    cmd.query_async::<()>(conn).await?;
    Ok(())
}

async fn pipelined_mset_with_ttl<C: ConnectionLike>(
    conn: &mut C,
    entries: &[(String, Vec<u8>)],
    ttl: RawTtl,
) -> Result<(), BackendError> {
    if entries.is_empty() {
        return Ok(());
    }
    if matches!(ttl, RawTtl::Keep) {
        return Err(BackendError::message(
            "mset_with_ttl does not support KEEPTTL",
        ));
    }
    let mut pipe = redis::pipe();
    for (k, v) in entries {
        pipe.add_command(build_set_cmd(k, v, ttl, SetCondition::Always));
    }
    pipe.query_async::<()>(conn).await?;
    Ok(())
}

async fn single_node_del<C: ConnectionLike>(
    conn: &mut C,
    keys: &[String],
) -> Result<u64, BackendError> {
    if keys.is_empty() {
        return Ok(0);
    }
    Ok(redis::cmd("DEL").arg(keys).query_async(conn).await?)
}

async fn single_node_exists<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
) -> Result<bool, BackendError> {
    let count: u64 = redis::cmd("EXISTS").arg(key).query_async(conn).await?;
    Ok(count > 0)
}

async fn single_node_pexpire<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
    ttl_ms: u64,
) -> Result<bool, BackendError> {
    let updated: i64 = redis::cmd("PEXPIRE")
        .arg(key)
        .arg(ttl_ms)
        .query_async(conn)
        .await?;
    Ok(updated == 1)
}

async fn single_node_persist<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
) -> Result<bool, BackendError> {
    let updated: i64 = redis::cmd("PERSIST").arg(key).query_async(conn).await?;
    Ok(updated == 1)
}

async fn single_node_pttl<C: ConnectionLike>(
    conn: &mut C,
    key: &str,
) -> Result<i64, BackendError> {
    Ok(redis::cmd("PTTL").arg(key).query_async(conn).await?)
}

macro_rules! impl_single_node_backend {
    ($ty:ty) => {
        impl RedisBackend for $ty {
            async fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
                let mut conn = self.clone();
                single_node_get(&mut conn, key).await
            }

            async fn get_ex_bytes(
                &self,
                key: &str,
                ttl: RawTtl,
            ) -> Result<Option<Vec<u8>>, BackendError> {
                let mut conn = self.clone();
                single_node_get_ex(&mut conn, key, ttl).await
            }

            async fn get_del_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
                let mut conn = self.clone();
                single_node_get_del(&mut conn, key).await
            }

            async fn mget_bytes(
                &self,
                keys: &[String],
            ) -> Result<Vec<Option<Vec<u8>>>, BackendError> {
                let mut conn = self.clone();
                single_node_mget(&mut conn, keys).await
            }

            async fn set_bytes(
                &self,
                key: &str,
                value: &[u8],
                ttl: RawTtl,
                cond: SetCondition,
            ) -> Result<bool, BackendError> {
                let mut conn = self.clone();
                single_node_set(&mut conn, key, value, ttl, cond).await
            }

            async fn mset_bytes(
                &self,
                entries: &[(String, Vec<u8>)],
            ) -> Result<(), BackendError> {
                let mut conn = self.clone();
                single_node_mset(&mut conn, entries).await
            }

            async fn mset_with_ttl_bytes(
                &self,
                entries: &[(String, Vec<u8>)],
                ttl: RawTtl,
            ) -> Result<(), BackendError> {
                let mut conn = self.clone();
                pipelined_mset_with_ttl(&mut conn, entries, ttl).await
            }

            async fn del_keys(&self, keys: &[String]) -> Result<u64, BackendError> {
                let mut conn = self.clone();
                single_node_del(&mut conn, keys).await
            }

            async fn exists_key(&self, key: &str) -> Result<bool, BackendError> {
                let mut conn = self.clone();
                single_node_exists(&mut conn, key).await
            }

            async fn pexpire_key(&self, key: &str, ttl_ms: u64) -> Result<bool, BackendError> {
                let mut conn = self.clone();
                single_node_pexpire(&mut conn, key, ttl_ms).await
            }

            async fn persist_key(&self, key: &str) -> Result<bool, BackendError> {
                let mut conn = self.clone();
                single_node_persist(&mut conn, key).await
            }

            async fn pttl_key(&self, key: &str) -> Result<i64, BackendError> {
                let mut conn = self.clone();
                single_node_pttl(&mut conn, key).await
            }
        }
    };
}

impl_single_node_backend!(ConnectionManager);
impl_single_node_backend!(MultiplexedConnection);

/// Cluster backend implementation using slot-routed pipelines for multi-key commands
/// so keys spanning different hash slots do not fail with `CROSSSLOT`.
#[cfg(feature = "cluster")]
impl RedisBackend for redis::cluster_async::ClusterConnection {
    async fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let mut conn = self.clone();
        single_node_get(&mut conn, key).await
    }

    async fn get_ex_bytes(
        &self,
        key: &str,
        ttl: RawTtl,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        let mut conn = self.clone();
        single_node_get_ex(&mut conn, key, ttl).await
    }

    async fn get_del_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let mut conn = self.clone();
        single_node_get_del(&mut conn, key).await
    }

    async fn mget_bytes(&self, keys: &[String]) -> Result<Vec<Option<Vec<u8>>>, BackendError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.clone();
        let mut pipe = redis::pipe();
        for key in keys {
            pipe.cmd("GET").arg(key);
        }
        Ok(pipe.query_async(&mut conn).await?)
    }

    async fn set_bytes(
        &self,
        key: &str,
        value: &[u8],
        ttl: RawTtl,
        cond: SetCondition,
    ) -> Result<bool, BackendError> {
        let mut conn = self.clone();
        single_node_set(&mut conn, key, value, ttl, cond).await
    }

    async fn mset_bytes(&self, entries: &[(String, Vec<u8>)]) -> Result<(), BackendError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut conn = self.clone();
        let mut pipe = redis::pipe();
        for (k, v) in entries {
            pipe.cmd("SET").arg(k).arg(v.as_slice());
        }
        pipe.query_async::<()>(&mut conn).await?;
        Ok(())
    }

    async fn mset_with_ttl_bytes(
        &self,
        entries: &[(String, Vec<u8>)],
        ttl: RawTtl,
    ) -> Result<(), BackendError> {
        let mut conn = self.clone();
        pipelined_mset_with_ttl(&mut conn, entries, ttl).await
    }

    async fn del_keys(&self, keys: &[String]) -> Result<u64, BackendError> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut conn = self.clone();
        let mut pipe = redis::pipe();
        for key in keys {
            pipe.cmd("DEL").arg(key);
        }
        let counts: Vec<u64> = pipe.query_async(&mut conn).await?;
        Ok(counts.into_iter().sum())
    }

    async fn exists_key(&self, key: &str) -> Result<bool, BackendError> {
        let mut conn = self.clone();
        single_node_exists(&mut conn, key).await
    }

    async fn pexpire_key(&self, key: &str, ttl_ms: u64) -> Result<bool, BackendError> {
        let mut conn = self.clone();
        single_node_pexpire(&mut conn, key, ttl_ms).await
    }

    async fn persist_key(&self, key: &str) -> Result<bool, BackendError> {
        let mut conn = self.clone();
        single_node_persist(&mut conn, key).await
    }

    async fn pttl_key(&self, key: &str) -> Result<i64, BackendError> {
        let mut conn = self.clone();
        single_node_pttl(&mut conn, key).await
    }
}
