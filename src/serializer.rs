//! Serialization subsystem with zero-cost built-in dispatch and pluggable custom serializers.

#[cfg(feature = "json")]
pub mod json;
#[cfg(feature = "msgpack")]
pub mod msgpack;

use std::fmt;
#[cfg(feature = "custom-serializers")]
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

#[cfg(feature = "custom-serializers")]
use crate::error::BoxError;
use crate::error::Error;
use crate::header::SerializerId;

#[cfg(feature = "json")]
pub use self::json::JsonSerializer;
#[cfg(feature = "msgpack")]
pub use self::msgpack::MsgPackSerializer;

/// Trait for plugging in custom Serde formats (e.g., CBOR, Postcard, Bincode) with full
/// header-based dynamic decoding.
///
/// Custom serializers **must** return a [`SerializerId`] in the `128..=255` range (created via
/// [`SerializerId::custom`]). This invariant is validated at [`crate::CacheBuilder::build`].
#[cfg(feature = "custom-serializers")]
pub trait CustomSerializer: Send + Sync + 'static {
    /// Wire format ID; must be in `128..=255`.
    fn format_id(&self) -> SerializerId;

    /// Low-cardinality identifier for metrics and tracing spans (e.g., `"cbor"`, `"postcard"`).
    fn name(&self) -> &'static str;

    /// Serialize an erased [`serde::Serialize`] value into bytes.
    fn serialize_erased(&self, value: &dyn erased_serde::Serialize) -> Result<Vec<u8>, BoxError>;

    /// Invoke `callback` with an erased deserializer borrowing from `data`.
    fn deserialize_erased<'de>(
        &self,
        data: &'de [u8],
        callback: &mut dyn FnMut(
            &mut dyn erased_serde::Deserializer<'de>,
        ) -> Result<(), erased_serde::Error>,
    ) -> Result<(), BoxError>;
}

/// Configuration wrapper accepted by [`crate::CacheBuilder::serializer`] and
/// [`crate::CacheBuilder::decode_serializer`].
#[derive(Clone)]
pub struct SerializerConfig {
    pub(crate) inner: RegisteredSerializer,
}

impl fmt::Debug for SerializerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SerializerConfig")
            .field("format_id", &self.format_id())
            .field("name", &self.name())
            .finish()
    }
}

impl SerializerConfig {
    /// Wrap a [`CustomSerializer`] into a [`SerializerConfig`].
    #[cfg(feature = "custom-serializers")]
    pub fn custom(serializer: impl CustomSerializer) -> Self {
        Self {
            inner: RegisteredSerializer::Custom(Arc::new(serializer)),
        }
    }

    /// Return the configured serializer's wire format ID.
    pub fn format_id(&self) -> SerializerId {
        self.inner.format_id()
    }

    /// Return the configured serializer's low-cardinality name.
    pub fn name(&self) -> &'static str {
        self.inner.name()
    }
}

#[cfg(feature = "msgpack")]
impl From<MsgPackSerializer> for SerializerConfig {
    fn from(ser: MsgPackSerializer) -> Self {
        Self {
            inner: RegisteredSerializer::MsgPack(ser),
        }
    }
}

#[cfg(feature = "json")]
impl From<JsonSerializer> for SerializerConfig {
    fn from(ser: JsonSerializer) -> Self {
        Self {
            inner: RegisteredSerializer::Json(ser),
        }
    }
}

/// Internal O(1) dispatch entry stored in `[Option<RegisteredSerializer>; 256]`.
#[derive(Clone)]
pub(crate) enum RegisteredSerializer {
    #[cfg(feature = "msgpack")]
    MsgPack(MsgPackSerializer),
    #[cfg(feature = "json")]
    Json(JsonSerializer),
    #[cfg(feature = "custom-serializers")]
    Custom(Arc<dyn CustomSerializer>),
}

impl RegisteredSerializer {
    pub(crate) fn format_id(&self) -> SerializerId {
        match *self {
            #[cfg(feature = "msgpack")]
            Self::MsgPack(ser) => ser.format_id(),
            #[cfg(feature = "json")]
            Self::Json(ser) => ser.format_id(),
            #[cfg(feature = "custom-serializers")]
            Self::Custom(ref ser) => ser.format_id(),
        }
    }

    pub(crate) fn name(&self) -> &'static str {
        match *self {
            #[cfg(feature = "msgpack")]
            Self::MsgPack(ser) => ser.name(),
            #[cfg(feature = "json")]
            Self::Json(ser) => ser.name(),
            #[cfg(feature = "custom-serializers")]
            Self::Custom(ref ser) => ser.name(),
        }
    }

    pub(crate) fn is_custom(&self) -> bool {
        match *self {
            #[cfg(feature = "msgpack")]
            Self::MsgPack(_) => false,
            #[cfg(feature = "json")]
            Self::Json(_) => false,
            #[cfg(feature = "custom-serializers")]
            Self::Custom(_) => true,
        }
    }

    #[allow(unused_variables)]
    pub(crate) fn serialize<T: Serialize + ?Sized>(&self, value: &T) -> Result<Vec<u8>, Error> {
        match *self {
            #[cfg(feature = "msgpack")]
            Self::MsgPack(ser) => ser.serialize(value),
            #[cfg(feature = "json")]
            Self::Json(ser) => ser.serialize(value),
            #[cfg(feature = "custom-serializers")]
            Self::Custom(ref ser) => {
                ser.serialize_erased(&value)
                    .map_err(|source| Error::Serialization {
                        serializer: ser.name(),
                        source,
                    })
            }
        }
    }

    #[allow(unused_variables)]
    pub(crate) fn deserialize<T: DeserializeOwned>(&self, data: &[u8]) -> Result<T, Error> {
        match *self {
            #[cfg(feature = "msgpack")]
            Self::MsgPack(ser) => ser.deserialize(data),
            #[cfg(feature = "json")]
            Self::Json(ser) => ser.deserialize(data),
            #[cfg(feature = "custom-serializers")]
            Self::Custom(ref ser) => {
                let mut result: Option<T> = None;
                ser.deserialize_erased(data, &mut |de| {
                    result = Some(erased_serde::deserialize(de)?);
                    Ok(())
                })
                .map_err(|source| Error::Deserialization {
                    serializer: ser.name(),
                    source,
                })?;
                result.ok_or_else(|| Error::Deserialization {
                    serializer: ser.name(),
                    source: "custom serializer did not invoke deserializer callback".into(),
                })
            }
        }
    }
}

#[cfg(all(test, any(feature = "msgpack", feature = "json")))]
mod tests {
    #[cfg(any(feature = "msgpack", feature = "json"))]
    use std::collections::BTreeMap;

    #[cfg(any(feature = "msgpack", feature = "json"))]
    use serde::{Deserialize, Serialize};

    use super::*;

    #[cfg(any(feature = "msgpack", feature = "json"))]
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct SamplePayload {
        id: u64,
        name: String,
        tags: Vec<String>,
        active: bool,
        optional: Option<i32>,
        metadata: BTreeMap<String, String>,
        kind: SampleKind,
    }

    #[cfg(any(feature = "msgpack", feature = "json"))]
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum SampleKind {
        Basic,
        Weighted(f64),
        Detailed { code: u16, label: String },
    }

    #[cfg(any(feature = "msgpack", feature = "json"))]
    fn sample_payload() -> SamplePayload {
        let mut metadata = BTreeMap::new();
        metadata.insert("env".to_string(), "prod".to_string());
        metadata.insert("region".to_string(), "us-east-1".to_string());
        SamplePayload {
            id: 42,
            name: "widget".to_string(),
            tags: vec!["a".to_string(), "b".to_string()],
            active: true,
            optional: Some(-7),
            metadata,
            kind: SampleKind::Detailed {
                code: 200,
                label: "ok".to_string(),
            },
        }
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_named_and_compact_round_trip() {
        let sample = sample_payload();

        let named = MsgPackSerializer::default();
        assert!(named.is_named());
        let bytes = named.serialize(&sample).unwrap();
        let decoded: SamplePayload = named.deserialize(&bytes).unwrap();
        assert_eq!(decoded, sample);

        let compact = MsgPackSerializer::compact();
        assert!(!compact.is_named());
        let compact_bytes = compact.serialize(&sample).unwrap();
        assert!(compact_bytes.len() < bytes.len());
        let decoded_compact: SamplePayload = compact.deserialize(&compact_bytes).unwrap();
        assert_eq!(decoded_compact, sample);
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_named_supports_schema_evolution() {
        #[derive(Serialize)]
        struct UserV1 {
            id: u64,
            name: String,
        }

        #[derive(Debug, PartialEq, Deserialize)]
        struct UserV2 {
            // Reordered fields + newly added optional field
            name: String,
            id: u64,
            #[serde(default)]
            email: Option<String>,
        }

        #[derive(Serialize)]
        struct UserV3 {
            id: u64,
            name: String,
            extra_ignored_field: String,
        }

        let ser = MsgPackSerializer::default();
        let v1_bytes = ser
            .serialize(&UserV1 {
                id: 1,
                name: "alice".to_string(),
            })
            .unwrap();
        let v2: UserV2 = ser.deserialize(&v1_bytes).unwrap();
        assert_eq!(
            v2,
            UserV2 {
                name: "alice".to_string(),
                id: 1,
                email: None,
            }
        );

        let v3_bytes = ser
            .serialize(&UserV3 {
                id: 2,
                name: "bob".to_string(),
                extra_ignored_field: "ignored".to_string(),
            })
            .unwrap();
        let v2_from_v3: UserV2 = ser.deserialize(&v3_bytes).unwrap();
        assert_eq!(
            v2_from_v3,
            UserV2 {
                name: "bob".to_string(),
                id: 2,
                email: None,
            }
        );
    }

    #[cfg(feature = "json")]
    #[test]
    fn json_round_trip() {
        let sample = sample_payload();
        let ser = JsonSerializer;
        let bytes = ser.serialize(&sample).unwrap();
        let decoded: SamplePayload = ser.deserialize(&bytes).unwrap();
        assert_eq!(decoded, sample);
    }

    #[cfg(all(feature = "custom-serializers", feature = "json"))]
    #[test]
    fn custom_serializer_dispatch_round_trip() {
        struct CustomJson;

        impl CustomSerializer for CustomJson {
            fn format_id(&self) -> SerializerId {
                SerializerId::custom(200).unwrap()
            }

            fn name(&self) -> &'static str {
                "custom-json"
            }

            fn serialize_erased(
                &self,
                value: &dyn erased_serde::Serialize,
            ) -> Result<Vec<u8>, BoxError> {
                let mut out = Vec::new();
                let mut serializer = serde_json::Serializer::new(&mut out);
                erased_serde::serialize(value, &mut serializer)?;
                Ok(out)
            }

            fn deserialize_erased<'de>(
                &self,
                data: &'de [u8],
                callback: &mut dyn FnMut(
                    &mut dyn erased_serde::Deserializer<'de>,
                ) -> Result<(), erased_serde::Error>,
            ) -> Result<(), BoxError> {
                let mut de = serde_json::Deserializer::from_slice(data);
                let mut erased = <dyn erased_serde::Deserializer<'_>>::erase(&mut de);
                callback(&mut erased)?;
                Ok(())
            }
        }

        let cfg = SerializerConfig::custom(CustomJson);
        assert_eq!(cfg.format_id(), SerializerId::custom(200).unwrap());
        assert_eq!(cfg.name(), "custom-json");

        let sample = sample_payload();
        let bytes = cfg.inner.serialize(&sample).unwrap();
        let decoded: SamplePayload = cfg.inner.deserialize(&bytes).unwrap();
        assert_eq!(decoded, sample);
    }
}
