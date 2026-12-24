//! MessagePack serializer backed by `rmp-serde`.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::Error;
use crate::header::SerializerId;

/// Built-in MessagePack serializer (`SerializerId::MSGPACK`, ID `1`).
///
/// By default ([`MsgPackSerializer::default`] / [`MsgPackSerializer::new`]), structs are encoded
/// as field-name keyed maps (`rmp_serde::to_vec_named`) for safe rolling deployments when fields
/// are added or reordered. Use [`MsgPackSerializer::compact`] to opt into positional array
/// encoding when maximum compactness is desired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MsgPackSerializer {
    named: bool,
}

impl Default for MsgPackSerializer {
    fn default() -> Self {
        Self::new()
    }
}

impl MsgPackSerializer {
    /// Create a MessagePack serializer using named struct map encoding (default, schema-evolution safe).
    pub const fn new() -> Self {
        Self { named: true }
    }

    /// Create a MessagePack serializer using compact positional array encoding for structs.
    pub const fn compact() -> Self {
        Self { named: false }
    }

    /// Returns `true` if structs are serialized as field-name keyed maps.
    pub const fn is_named(&self) -> bool {
        self.named
    }

    /// Wire format ID (`SerializerId::MSGPACK`).
    pub const fn format_id(&self) -> SerializerId {
        SerializerId::MSGPACK
    }

    /// Low-cardinality serializer name for observability (`"msgpack"`).
    pub const fn name(&self) -> &'static str {
        "msgpack"
    }

    /// Serialize `value` into MessagePack bytes.
    pub fn serialize<T: Serialize + ?Sized>(&self, value: &T) -> Result<Vec<u8>, Error> {
        let res = if self.named {
            rmp_serde::to_vec_named(value)
        } else {
            rmp_serde::to_vec(value)
        };
        res.map_err(|source| Error::Serialization {
            serializer: self.name(),
            source: Box::new(source),
        })
    }

    /// Deserialize `data` from MessagePack bytes into `T`.
    pub fn deserialize<T: DeserializeOwned>(&self, data: &[u8]) -> Result<T, Error> {
        rmp_serde::from_slice(data).map_err(|source| Error::Deserialization {
            serializer: self.name(),
            source: Box::new(source),
        })
    }
}
