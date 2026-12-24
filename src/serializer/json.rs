//! JSON serializer backed by `serde_json`.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::Error;
use crate::header::SerializerId;

/// Built-in UTF-8 JSON serializer (`SerializerId::JSON`, ID `2`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JsonSerializer;

impl JsonSerializer {
    /// Wire format ID (`SerializerId::JSON`).
    pub const fn format_id(&self) -> SerializerId {
        SerializerId::JSON
    }

    /// Low-cardinality serializer name for observability (`"json"`).
    pub const fn name(&self) -> &'static str {
        "json"
    }

    /// Serialize `value` into UTF-8 JSON bytes.
    pub fn serialize<T: Serialize + ?Sized>(&self, value: &T) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(value).map_err(|source| Error::Serialization {
            serializer: self.name(),
            source: Box::new(source),
        })
    }

    /// Deserialize `data` from UTF-8 JSON bytes into `T`.
    pub fn deserialize<T: DeserializeOwned>(&self, data: &[u8]) -> Result<T, Error> {
        serde_json::from_slice(data).map_err(|source| Error::Deserialization {
            serializer: self.name(),
            source: Box::new(source),
        })
    }
}
