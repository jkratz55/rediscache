//! Unified [`Cache`] implementation and encode/decode pipeline.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::backend::{RedisBackend, SetCondition};
use crate::builder::CacheBuilder;
use crate::compression::CompressionCodec;
use crate::error::{BuildError, CompressionError, Error, HeaderError};
use crate::header::{CodecId, Header, SerializerId};
use crate::otel::Observer;
use crate::serializer::RegisteredSerializer;
use crate::ttl::{Ttl, TtlStatus, duration_to_px_ms};

/// Metadata returned by [`Cache::inspect_raw`] for debugging and inspection tooling.
#[derive(Debug, Clone)]
pub struct RawEntry {
    /// Parsed 4-byte wire header, or the [`HeaderError`] if malformed/unsupported.
    pub header: Result<Header, HeaderError>,
    /// Total wire length in bytes (including the 4-byte header when valid).
    pub raw_len: usize,
    /// Remaining time-to-live status of the key.
    pub ttl: TtlStatus,
    /// Raw bytes stored in Redis/Valkey/Dragonfly.
    pub raw_bytes: Vec<u8>,
}

pub(crate) struct CacheInner {
    pub(crate) active_serializer_id: SerializerId,
    pub(crate) serializers: [Option<RegisteredSerializer>; 256],
    pub(crate) active_codec_id: CodecId,
    pub(crate) codecs: [Option<Arc<dyn CompressionCodec>>; 256],
    pub(crate) min_compress_size: Option<usize>,
    #[cfg(feature = "tokio")]
    pub(crate) blocking_threshold: Option<usize>,
    pub(crate) key_prefix: Option<String>,
    pub(crate) mget_batch_size: Option<usize>,
    pub(crate) observer: Observer,
}

/// Unified, cheaply cloneable, thread-safe cache for Redis, Valkey, and Dragonfly.
///
/// Defaults to `redis::aio::ConnectionManager` when the `tokio` feature is enabled so
/// callers can write `Cache` without explicit type arguments.
#[cfg(feature = "tokio")]
#[derive(Clone)]
pub struct Cache<B = redis::aio::ConnectionManager> {
    backend: B,
    inner: Arc<CacheInner>,
}

/// Unified, cheaply cloneable, thread-safe cache for Redis, Valkey, and Dragonfly.
#[cfg(not(feature = "tokio"))]
#[derive(Clone)]
pub struct Cache<B> {
    backend: B,
    inner: Arc<CacheInner>,
}

impl<B> fmt::Debug for Cache<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ser_name = self.inner.serializers[self.inner.active_serializer_id.as_u8() as usize]
            .as_ref()
            .map(|s| s.name());
        let codec_name = self.inner.codecs[self.inner.active_codec_id.as_u8() as usize]
            .as_ref()
            .map(|c| c.name());
        let mut s = f.debug_struct("Cache");
        s.field("backend", &std::any::type_name::<B>())
            .field("active_serializer", &ser_name)
            .field("active_codec", &codec_name)
            .field("min_compress_size", &self.inner.min_compress_size);
        #[cfg(feature = "tokio")]
        s.field("blocking_threshold", &self.inner.blocking_threshold);
        s.field("key_prefix", &self.inner.key_prefix)
            .field("mget_batch_size", &self.inner.mget_batch_size)
            .finish()
    }
}

struct EncodedPayload {
    wire: Vec<u8>,
    serializer_name: &'static str,
    codec_name: &'static str,
    serialized_len: usize,
}

struct DecodedPayload<T> {
    value: T,
    serializer_name: &'static str,
    codec_name: &'static str,
    wire_len: usize,
    serialized_len: usize,
}

impl<B: RedisBackend> Cache<B> {
    pub(crate) fn from_parts(backend: B, inner: Arc<CacheInner>) -> Self {
        Self { backend, inner }
    }

    /// Create a cache with defaults: MessagePack serializer (when `msgpack` feature is enabled),
    /// no compression, no key prefix, and no OpenTelemetry observer.
    pub fn new(backend: B) -> Result<Self, BuildError> {
        Self::builder(backend).build()
    }

    /// Start configuring a cache via the fluent [`CacheBuilder`].
    pub fn builder(backend: B) -> CacheBuilder<B> {
        CacheBuilder::new(backend)
    }

    /// Escape hatch to access the underlying [`RedisBackend`] / connection.
    pub fn backend(&self) -> &B {
        &self.backend
    }

    fn format_key<'a>(&self, key: &'a str) -> Cow<'a, str> {
        match &self.inner.key_prefix {
            Some(prefix) => {
                let mut full = String::with_capacity(prefix.len() + key.len());
                full.push_str(prefix);
                full.push_str(key);
                Cow::Owned(full)
            }
            None => Cow::Borrowed(key),
        }
    }

    fn active_serializer(&self) -> &RegisteredSerializer {
        self.inner.serializers[self.inner.active_serializer_id.as_u8() as usize]
            .as_ref()
            .expect("active serializer validated at build time")
    }

    fn active_codec(&self) -> &Arc<dyn CompressionCodec> {
        self.inner.codecs[self.inner.active_codec_id.as_u8() as usize]
            .as_ref()
            .expect("active codec validated at build time")
    }

    async fn encode_value<T: Serialize + ?Sized>(
        &self,
        value: &T,
    ) -> Result<EncodedPayload, Error> {
        let observer = &self.inner.observer;
        let observe = observer.is_active();
        let serializer = self.active_serializer();
        let serializer_id = serializer.format_id();
        let serializer_name = serializer.name();

        let ser_start = observe.then(Instant::now);
        let serialized = match serializer.serialize(value) {
            Ok(bytes) => {
                if let Some(start) = ser_start {
                    observer.record_serialization_duration(
                        serializer_name,
                        "encode",
                        start.elapsed().as_secs_f64(),
                    );
                }
                bytes
            }
            Err(err) => {
                if let Some(start) = ser_start {
                    observer.record_serialization_duration(
                        serializer_name,
                        "encode",
                        start.elapsed().as_secs_f64(),
                    );
                }
                if observe {
                    observer.record_serialization_error(serializer_name, "encode");
                }
                return Err(err);
            }
        };

        let serialized_len = serialized.len();
        let should_compress = self.inner.active_codec_id != CodecId::NONE
            && self
                .inner
                .min_compress_size
                .is_none_or(|min| serialized_len >= min);

        let (codec_id, codec_name, body) = if should_compress {
            let codec = self.active_codec().clone();
            let cid = codec.codec_id();
            let cname = codec.name();

            let comp_start = observe.then(Instant::now);
            let compressed = self.compress_bytes(codec, serialized).await;
            match compressed {
                Ok(bytes) => {
                    if let Some(start) = comp_start {
                        observer.record_compression_duration(
                            cname,
                            "compress",
                            start.elapsed().as_secs_f64(),
                        );
                    }
                    (cid, cname, bytes)
                }
                Err(err) => {
                    if let Some(start) = comp_start {
                        observer.record_compression_duration(
                            cname,
                            "compress",
                            start.elapsed().as_secs_f64(),
                        );
                    }
                    if observe {
                        observer.record_compression_error(
                            cname,
                            "compress",
                            compression_error_type(&err),
                        );
                    }
                    return Err(Error::Compression(err));
                }
            }
        } else {
            (CodecId::NONE, "none", serialized)
        };

        let header = Header::new(serializer_id, codec_id).encode();
        let mut wire = Vec::with_capacity(Header::LEN + body.len());
        wire.extend_from_slice(&header);
        wire.extend_from_slice(&body);

        if observe {
            observer.record_value_size(serializer_name, codec_name, "write", wire.len() as u64);
            observer.record_serialized_size(serializer_name, "write", serialized_len as u64);
        }

        Ok(EncodedPayload {
            wire,
            serializer_name,
            codec_name,
            serialized_len,
        })
    }

    async fn compress_bytes(
        &self,
        codec: Arc<dyn CompressionCodec>,
        input: Vec<u8>,
    ) -> Result<Vec<u8>, CompressionError> {
        #[cfg(feature = "tokio")]
        if let Some(threshold) = self.inner.blocking_threshold
            && input.len() >= threshold
        {
            let codec_name = codec.name();
            return tokio::task::spawn_blocking(move || codec.compress(&input))
                .await
                .map_err(|join_err| CompressionError::Compress {
                    codec: codec_name,
                    source: Box::new(join_err),
                })?;
        }
        codec.compress(&input)
    }

    async fn decompress_bytes(
        &self,
        codec: Arc<dyn CompressionCodec>,
        raw: Vec<u8>,
    ) -> Result<Vec<u8>, CompressionError> {
        #[cfg(feature = "tokio")]
        if let Some(threshold) = self.inner.blocking_threshold
            && raw.len().saturating_sub(Header::LEN) >= threshold
        {
            let codec_name = codec.name();
            return tokio::task::spawn_blocking(move || codec.decompress(&raw[Header::LEN..]))
                .await
                .map_err(|join_err| CompressionError::Decompress {
                    codec: codec_name,
                    source: Box::new(join_err),
                })?;
        }
        codec.decompress(&raw[Header::LEN..])
    }

    async fn decode_value<T: DeserializeOwned>(
        &self,
        raw: Vec<u8>,
    ) -> Result<DecodedPayload<T>, Error> {
        let observer = &self.inner.observer;
        let observe = observer.is_active();
        let wire_len = raw.len();

        let header = match Header::parse(&raw) {
            Ok((header, _)) => header,
            Err(HeaderError::Invalid) => {
                if observe {
                    observer.record_decode_error("invalid");
                }
                return Err(Error::Header(HeaderError::Invalid));
            }
            Err(HeaderError::UnsupportedVersion(ver)) => {
                if observe {
                    observer.record_decode_error("unsupported_format");
                }
                return Err(Error::Header(HeaderError::UnsupportedVersion(ver)));
            }
        };

        let Some(codec) = self.inner.codecs[header.codec_id.as_u8() as usize].clone() else {
            if observe {
                observer.record_decode_error("unsupported_format");
            }
            return Err(Error::UnsupportedCodec(header.codec_id.as_u8()));
        };

        let Some(serializer) = &self.inner.serializers[header.serializer_id.as_u8() as usize]
        else {
            if observe {
                observer.record_decode_error("unsupported_format");
            }
            return Err(Error::UnsupportedSerializer(header.serializer_id.as_u8()));
        };

        let serializer_name = serializer.name();
        let codec_name = codec.name();

        if observe {
            observer.record_value_size(serializer_name, codec_name, "read", wire_len as u64);
        }

        // Zero-copy fast path for CodecId::NONE
        let serialized: Cow<'_, [u8]> = if header.codec_id == CodecId::NONE {
            Cow::Borrowed(&raw[Header::LEN..])
        } else {
            let comp_start = observe.then(Instant::now);
            match self.decompress_bytes(codec, raw).await {
                Ok(bytes) => {
                    if let Some(start) = comp_start {
                        observer.record_compression_duration(
                            codec_name,
                            "decompress",
                            start.elapsed().as_secs_f64(),
                        );
                    }
                    Cow::Owned(bytes)
                }
                Err(err) => {
                    if let Some(start) = comp_start {
                        observer.record_compression_duration(
                            codec_name,
                            "decompress",
                            start.elapsed().as_secs_f64(),
                        );
                    }
                    if observe {
                        observer.record_compression_error(
                            codec_name,
                            "decompress",
                            compression_error_type(&err),
                        );
                        let reason = match err {
                            CompressionError::MaxDecodedSizeExceeded { .. } => "size_limit",
                            _ => "invalid",
                        };
                        observer.record_decode_error(reason);
                    }
                    return Err(Error::Compression(err));
                }
            }
        };

        let serialized_len = serialized.len();
        if observe {
            observer.record_serialized_size(serializer_name, "read", serialized_len as u64);
        }

        let ser_start = observe.then(Instant::now);
        match serializer.deserialize::<T>(&serialized) {
            Ok(value) => {
                if let Some(start) = ser_start {
                    observer.record_serialization_duration(
                        serializer_name,
                        "decode",
                        start.elapsed().as_secs_f64(),
                    );
                }
                Ok(DecodedPayload {
                    value,
                    serializer_name,
                    codec_name,
                    wire_len,
                    serialized_len,
                })
            }
            Err(err) => {
                if let Some(start) = ser_start {
                    observer.record_serialization_duration(
                        serializer_name,
                        "decode",
                        start.elapsed().as_secs_f64(),
                    );
                }
                if observe {
                    observer.record_serialization_error(serializer_name, "decode");
                    observer.record_decode_error("invalid");
                }
                Err(err)
            }
        }
    }

    // --- Reads ---

    /// Fetch and decode a value by key. Returns `Ok(None)` on cache miss.
    pub async fn get<T: DeserializeOwned>(&self, key: impl AsRef<str>) -> Result<Option<T>, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("get", Some(key_str), None, |mut guard| async move {
                let full_key = self.format_key(key_str);

                let raw = match self.backend.get_bytes(&full_key).await {
                    Ok(v) => v,
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let Some(raw) = raw else {
                    self.inner.observer.record_lookup("get", false);
                    guard.set_hit(false);
                    guard.finish_ok();
                    return Ok(None);
                };

                self.inner.observer.record_lookup("get", true);
                guard.set_hit(true);

                match self.decode_value::<T>(raw).await {
                    Ok(decoded) => {
                        guard.set_serializer(decoded.serializer_name);
                        guard.set_codec(decoded.codec_name);
                        guard.set_value_sizes(
                            decoded.wire_len as u64,
                            decoded.serialized_len as u64,
                        );
                        guard.finish_ok();
                        Ok(Some(decoded.value))
                    }
                    Err(err) => {
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Atomically fetch a value and update its expiration (`GETEX`).
    ///
    /// [`Ttl::Duration`] sets a new TTL; [`Ttl::Persist`] removes any expiration (`PERSIST`).
    /// [`Ttl::Keep`] is rejected with [`Error::InvalidTtl`].
    pub async fn get_and_expire<T: DeserializeOwned>(
        &self,
        key: impl AsRef<str>,
        ttl: impl Into<Ttl>,
    ) -> Result<Option<T>, Error> {
        let key_str = key.as_ref();
        let ttl = ttl.into();
        self.inner
            .observer
            .observe(
                "get_and_expire",
                Some(key_str),
                None,
                |mut guard| async move {
                    let raw_ttl = match ttl.to_raw_ttl(false) {
                        Ok(t) => t,
                        Err(err) => {
                            guard.finish_err(&err);
                            return Err(err);
                        }
                    };

                    let full_key = self.format_key(key_str);
                    let raw = match self.backend.get_ex_bytes(&full_key, raw_ttl).await {
                        Ok(v) => v,
                        Err(err) => {
                            let err = Error::Backend(err);
                            guard.finish_err(&err);
                            return Err(err);
                        }
                    };

                    let Some(raw) = raw else {
                        self.inner.observer.record_lookup("get_and_expire", false);
                        guard.set_hit(false);
                        guard.finish_ok();
                        return Ok(None);
                    };

                    self.inner.observer.record_lookup("get_and_expire", true);
                    guard.set_hit(true);

                    match self.decode_value::<T>(raw).await {
                        Ok(decoded) => {
                            guard.set_serializer(decoded.serializer_name);
                            guard.set_codec(decoded.codec_name);
                            guard.set_value_sizes(
                                decoded.wire_len as u64,
                                decoded.serialized_len as u64,
                            );
                            guard.finish_ok();
                            Ok(Some(decoded.value))
                        }
                        Err(err) => {
                            guard.finish_err(&err);
                            Err(err)
                        }
                    }
                },
            )
            .await
    }

    /// Atomically fetch and delete a value (`GETDEL`).
    ///
    /// # Warning: Data Loss on Decode Failure
    ///
    /// Redis deletes the key atomically as part of `GETDEL` before returning the raw bytes to
    /// the client. If decoding fails (for example, due to a mismatched type `T`, an unregistered
    /// serializer/codec, a corrupt header, or [`CompressionError::MaxDecodedSizeExceeded`]), the
    /// key has **already been deleted** from the server and the raw payload is not restored.
    ///
    /// If you need non-destructive decoding, use [`Cache::get`] followed by [`Cache::delete`].
    pub async fn get_del<T: DeserializeOwned>(
        &self,
        key: impl AsRef<str>,
    ) -> Result<Option<T>, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("get_del", Some(key_str), None, |mut guard| async move {
                let full_key = self.format_key(key_str);

                let raw = match self.backend.get_del_bytes(&full_key).await {
                    Ok(v) => v,
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let Some(raw) = raw else {
                    self.inner.observer.record_lookup("get_del", false);
                    guard.set_hit(false);
                    guard.finish_ok();
                    return Ok(None);
                };

                self.inner.observer.record_lookup("get_del", true);
                guard.set_hit(true);

                match self.decode_value::<T>(raw).await {
                    Ok(decoded) => {
                        guard.set_serializer(decoded.serializer_name);
                        guard.set_codec(decoded.codec_name);
                        guard.set_value_sizes(
                            decoded.wire_len as u64,
                            decoded.serialized_len as u64,
                        );
                        guard.finish_ok();
                        Ok(Some(decoded.value))
                    }
                    Err(err) => {
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    async fn fetch_mget_raw(&self, prefixed: &[String]) -> Result<Vec<Option<Vec<u8>>>, Error> {
        if prefixed.is_empty() {
            return Ok(Vec::new());
        }

        match self.inner.mget_batch_size {
            Some(batch_size) if prefixed.len() > batch_size => {
                let mut all = Vec::with_capacity(prefixed.len());
                for chunk in prefixed.chunks(batch_size) {
                    let part = self.backend.mget_bytes(chunk).await?;
                    all.extend(part);
                }
                Ok(all)
            }
            _ => Ok(self.backend.mget_bytes(prefixed).await?),
        }
    }

    /// Fetch multiple keys of the same type `T`. Missing keys are omitted from the returned map.
    ///
    /// Accepts arrays, slices, `Vec`s, or any `IntoIterator` yielding items that implement
    /// `AsRef<str>`. Map keys are always the unprefixed caller-provided keys, even when
    /// `key_prefix` is set. Respects `mget_batch_size` if configured. Empty iterables return
    /// an empty map without hitting the server.
    pub async fn mget<T: DeserializeOwned>(
        &self,
        keys: impl IntoIterator<Item: AsRef<str>>,
    ) -> Result<HashMap<String, T>, Error> {
        let prefixed: Vec<String> = keys
            .into_iter()
            .map(|k| self.format_key(k.as_ref()).into_owned())
            .collect();

        self.inner
            .observer
            .observe("mget", None, Some(prefixed.len()), |guard| async move {
                if prefixed.is_empty() {
                    guard.finish_ok();
                    return Ok(HashMap::new());
                }

                let raws = match self.fetch_mget_raw(&prefixed).await {
                    Ok(v) => v,
                    Err(err) => {
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let mut results = HashMap::with_capacity(prefixed.len());
                for (prefixed_key, maybe_raw) in prefixed.into_iter().zip(raws) {
                    match maybe_raw {
                        None => {
                            self.inner.observer.record_lookup("mget", false);
                        }
                        Some(raw) => {
                            self.inner.observer.record_lookup("mget", true);
                            match self.decode_value::<T>(raw).await {
                                Ok(decoded) => {
                                    let unprefixed = match &self.inner.key_prefix {
                                        Some(prefix) => prefixed_key
                                            .strip_prefix(prefix.as_str())
                                            .unwrap_or(&prefixed_key)
                                            .to_owned(),
                                        None => prefixed_key,
                                    };
                                    results.insert(unprefixed, decoded.value);
                                }
                                Err(err) => {
                                    guard.finish_err(&err);
                                    return Err(err);
                                }
                            }
                        }
                    }
                }

                guard.finish_ok();
                Ok(results)
            })
            .await
    }

    /// Fetch multiple keys preserving input order (`None` for misses, avoiding key cloning).
    ///
    /// Accepts arrays, slices, `Vec`s, or any `IntoIterator` yielding items that implement
    /// `AsRef<str>`. Respects `mget_batch_size` if configured. Empty iterables return an empty
    /// `Vec` without hitting the server.
    pub async fn mget_ordered<T: DeserializeOwned>(
        &self,
        keys: impl IntoIterator<Item: AsRef<str>>,
    ) -> Result<Vec<Option<T>>, Error> {
        let prefixed: Vec<String> = keys
            .into_iter()
            .map(|k| self.format_key(k.as_ref()).into_owned())
            .collect();

        self.inner
            .observer
            .observe(
                "mget_ordered",
                None,
                Some(prefixed.len()),
                |guard| async move {
                    if prefixed.is_empty() {
                        guard.finish_ok();
                        return Ok(Vec::new());
                    }

                    let raws = match self.fetch_mget_raw(&prefixed).await {
                        Ok(v) => v,
                        Err(err) => {
                            guard.finish_err(&err);
                            return Err(err);
                        }
                    };

                    let mut results = Vec::with_capacity(prefixed.len());
                    for maybe_raw in raws {
                        match maybe_raw {
                            None => {
                                self.inner.observer.record_lookup("mget_ordered", false);
                                results.push(None);
                            }
                            Some(raw) => {
                                self.inner.observer.record_lookup("mget_ordered", true);
                                match self.decode_value::<T>(raw).await {
                                    Ok(decoded) => results.push(Some(decoded.value)),
                                    Err(err) => {
                                        guard.finish_err(&err);
                                        return Err(err);
                                    }
                                }
                            }
                        }
                    }

                    guard.finish_ok();
                    Ok(results)
                },
            )
            .await
    }

    // --- Writes ---

    async fn set_internal<T: Serialize + ?Sized>(
        &self,
        op: &'static str,
        key: &str,
        value: &T,
        ttl: Ttl,
        cond: SetCondition,
    ) -> Result<bool, Error> {
        self.inner
            .observer
            .observe(op, Some(key), None, |mut guard| async move {
                let raw_ttl = match ttl.to_raw_ttl(true) {
                    Ok(t) => t,
                    Err(err) => {
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let encoded = match self.encode_value(value).await {
                    Ok(e) => e,
                    Err(err) => {
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                guard.set_serializer(encoded.serializer_name);
                guard.set_codec(encoded.codec_name);
                guard.set_value_sizes(encoded.wire.len() as u64, encoded.serialized_len as u64);

                let full_key = self.format_key(key);
                match self
                    .backend
                    .set_bytes(&full_key, &encoded.wire, raw_ttl, cond)
                    .await
                {
                    Ok(written) => {
                        guard.finish_ok();
                        Ok(written)
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Encode and store a value with the given TTL (`SET`).
    pub async fn set<T: Serialize + ?Sized>(
        &self,
        key: impl AsRef<str>,
        value: &T,
        ttl: impl Into<Ttl>,
    ) -> Result<(), Error> {
        self.set_internal("set", key.as_ref(), value, ttl.into(), SetCondition::Always)
            .await?;
        Ok(())
    }

    /// Store only if the key does not exist (`SET ... NX`). Returns `true` if set.
    pub async fn set_if_absent<T: Serialize + ?Sized>(
        &self,
        key: impl AsRef<str>,
        value: &T,
        ttl: impl Into<Ttl>,
    ) -> Result<bool, Error> {
        self.set_internal(
            "set_if_absent",
            key.as_ref(),
            value,
            ttl.into(),
            SetCondition::IfAbsent,
        )
        .await
    }

    /// Store only if the key already exists (`SET ... XX`). Returns `true` if updated.
    pub async fn set_if_present<T: Serialize + ?Sized>(
        &self,
        key: impl AsRef<str>,
        value: &T,
        ttl: impl Into<Ttl>,
    ) -> Result<bool, Error> {
        self.set_internal(
            "set_if_present",
            key.as_ref(),
            value,
            ttl.into(),
            SetCondition::IfPresent,
        )
        .await
    }

    /// Atomically set multiple key-value pairs without TTL (`MSET`).
    ///
    /// Accepts `HashMap`, `&[(K, &V)]`, `Vec<(K, V)>`, or any `IntoIterator<Item = (K, V)>`.
    pub async fn mset<K, V>(&self, entries: impl IntoIterator<Item = (K, V)>) -> Result<(), Error>
    where
        K: AsRef<str>,
        V: Serialize,
    {
        let items: Vec<(String, V)> = entries
            .into_iter()
            .map(|(key, value)| (self.format_key(key.as_ref()).into_owned(), value))
            .collect();

        self.inner
            .observer
            .observe("mset", None, Some(items.len()), |guard| async move {
                if items.is_empty() {
                    guard.finish_ok();
                    return Ok(());
                }

                let mut encoded_entries = Vec::with_capacity(items.len());
                for (full_key, value) in items {
                    let encoded = match self.encode_value(&value).await {
                        Ok(e) => e,
                        Err(err) => {
                            guard.finish_err(&err);
                            return Err(err);
                        }
                    };
                    encoded_entries.push((full_key, encoded.wire));
                }

                match self.backend.mset_bytes(&encoded_entries).await {
                    Ok(()) => {
                        guard.finish_ok();
                        Ok(())
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Set multiple key-value pairs with a shared TTL using a Redis pipeline (`SET ... PX`).
    ///
    /// Note: pipelined for a single network round-trip, **not** atomic across keys.
    /// [`Ttl::Keep`] is rejected with [`Error::InvalidTtl`].
    pub async fn mset_with_ttl<K, V>(
        &self,
        entries: impl IntoIterator<Item = (K, V)>,
        ttl: impl Into<Ttl>,
    ) -> Result<(), Error>
    where
        K: AsRef<str>,
        V: Serialize,
    {
        let ttl = ttl.into();
        let items: Vec<(String, V)> = entries
            .into_iter()
            .map(|(key, value)| (self.format_key(key.as_ref()).into_owned(), value))
            .collect();

        self.inner
            .observer
            .observe(
                "mset_with_ttl",
                None,
                Some(items.len()),
                |guard| async move {
                    let raw_ttl = match ttl.to_raw_ttl(false) {
                        Ok(t) => t,
                        Err(err) => {
                            guard.finish_err(&err);
                            return Err(err);
                        }
                    };

                    if items.is_empty() {
                        guard.finish_ok();
                        return Ok(());
                    }

                    let mut encoded_entries = Vec::with_capacity(items.len());
                    for (full_key, value) in items {
                        let encoded = match self.encode_value(&value).await {
                            Ok(e) => e,
                            Err(err) => {
                                guard.finish_err(&err);
                                return Err(err);
                            }
                        };
                        encoded_entries.push((full_key, encoded.wire));
                    }

                    match self
                        .backend
                        .mset_with_ttl_bytes(&encoded_entries, raw_ttl)
                        .await
                    {
                        Ok(()) => {
                            guard.finish_ok();
                            Ok(())
                        }
                        Err(err) => {
                            let err = Error::Backend(err);
                            guard.finish_err(&err);
                            Err(err)
                        }
                    }
                },
            )
            .await
    }

    // --- Key Management ---

    /// Delete a single key (`DEL`). Returns `true` if the key existed and was removed.
    pub async fn delete(&self, key: impl AsRef<str>) -> Result<bool, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("delete", Some(key_str), None, |guard| async move {
                let full_key = self.format_key(key_str).into_owned();

                match self.backend.del_keys(&[full_key]).await {
                    Ok(count) => {
                        guard.finish_ok();
                        Ok(count > 0)
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Delete multiple keys (`DEL`). Returns the count of keys actually removed.
    ///
    /// Accepts arrays, slices, `Vec`s, or any `IntoIterator` yielding items that implement
    /// `AsRef<str>`. Empty iterables return `Ok(0)` without hitting the server.
    pub async fn delete_many(
        &self,
        keys: impl IntoIterator<Item: AsRef<str>>,
    ) -> Result<u64, Error> {
        let prefixed: Vec<String> = keys
            .into_iter()
            .map(|k| self.format_key(k.as_ref()).into_owned())
            .collect();

        self.inner
            .observer
            .observe(
                "delete_many",
                None,
                Some(prefixed.len()),
                |guard| async move {
                    if prefixed.is_empty() {
                        guard.finish_ok();
                        return Ok(0);
                    }

                    match self.backend.del_keys(&prefixed).await {
                        Ok(count) => {
                            guard.finish_ok();
                            Ok(count)
                        }
                        Err(err) => {
                            let err = Error::Backend(err);
                            guard.finish_err(&err);
                            Err(err)
                        }
                    }
                },
            )
            .await
    }

    /// Check if a key exists (`EXISTS`).
    pub async fn exists(&self, key: impl AsRef<str>) -> Result<bool, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("exists", Some(key_str), None, |guard| async move {
                let full_key = self.format_key(key_str);

                match self.backend.exists_key(&full_key).await {
                    Ok(exists) => {
                        guard.finish_ok();
                        Ok(exists)
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Set or update expiration on an existing key (`PEXPIRE`).
    ///
    /// Returns `true` if timeout was set, `false` if the key does not exist.
    /// Returns `Err(Error::InvalidTtl)` if `ttl == Duration::ZERO`.
    pub async fn expire(&self, key: impl AsRef<str>, ttl: Duration) -> Result<bool, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("expire", Some(key_str), None, |guard| async move {
                let ttl_ms = match duration_to_px_ms(ttl) {
                    Ok(ms) => ms,
                    Err(err) => {
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let full_key = self.format_key(key_str);
                match self.backend.pexpire_key(&full_key, ttl_ms).await {
                    Ok(updated) => {
                        guard.finish_ok();
                        Ok(updated)
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Remove expiration from an existing key (`PERSIST`).
    ///
    /// Returns `true` if timeout was removed, `false` if the key did not exist or had no TTL.
    pub async fn persist(&self, key: impl AsRef<str>) -> Result<bool, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("persist", Some(key_str), None, |guard| async move {
                let full_key = self.format_key(key_str);

                match self.backend.persist_key(&full_key).await {
                    Ok(updated) => {
                        guard.finish_ok();
                        Ok(updated)
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    /// Query remaining time-to-live (`PTTL`).
    pub async fn ttl(&self, key: impl AsRef<str>) -> Result<TtlStatus, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("ttl", Some(key_str), None, |guard| async move {
                let full_key = self.format_key(key_str);

                match self.backend.pttl_key(&full_key).await {
                    Ok(pttl) => {
                        guard.finish_ok();
                        Ok(TtlStatus::from_pttl_ms(pttl))
                    }
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        Err(err)
                    }
                }
            })
            .await
    }

    // --- Introspection ---

    /// Read raw entry metadata without deserializing into a Rust type.
    pub async fn inspect_raw(&self, key: impl AsRef<str>) -> Result<Option<RawEntry>, Error> {
        let key_str = key.as_ref();
        self.inner
            .observer
            .observe("inspect_raw", Some(key_str), None, |guard| async move {
                let full_key = self.format_key(key_str);

                let raw_bytes = match self.backend.get_bytes(&full_key).await {
                    Ok(v) => v,
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let Some(raw_bytes) = raw_bytes else {
                    guard.finish_ok();
                    return Ok(None);
                };

                let pttl = match self.backend.pttl_key(&full_key).await {
                    Ok(v) => v,
                    Err(err) => {
                        let err = Error::Backend(err);
                        guard.finish_err(&err);
                        return Err(err);
                    }
                };

                let header = Header::parse(&raw_bytes).map(|(h, _)| h);
                let raw_len = raw_bytes.len();
                let ttl = TtlStatus::from_pttl_ms(pttl);

                guard.finish_ok();
                Ok(Some(RawEntry {
                    header,
                    raw_len,
                    ttl,
                    raw_bytes,
                }))
            })
            .await
    }
}

fn compression_error_type(err: &CompressionError) -> &'static str {
    match err {
        CompressionError::MaxDecodedSizeExceeded { .. } => "size_limit",
        CompressionError::Decompress { .. } => "corrupt",
        CompressionError::Compress { .. } | CompressionError::InvalidLevel { .. } => "other",
    }
}
