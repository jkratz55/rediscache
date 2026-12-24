//! Zero-downtime serializer and compression codec migration tests.

#![cfg(all(feature = "msgpack", feature = "json"))]

mod common;

use common::TestBackend;
use rediscache::{Cache, CodecId, Error, Header, SerializerId, Ttl};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Record {
    id: u64,
    payload: String,
    flags: Vec<bool>,
}

fn sample_record(id: u64) -> Record {
    Record {
        id,
        payload: "repeating-migration-payload-".repeat(32),
        flags: vec![true, false, true],
    }
}

#[cfg(all(
    feature = "json",
    feature = "msgpack",
    feature = "gzip",
    feature = "zstd"
))]
#[tokio::test]
async fn migrate_from_json_gzip_to_msgpack_zstd_without_flushing() {
    use rediscache::compression::{GzipCodec, ZstdCodec};
    use rediscache::serializer::{JsonSerializer, MsgPackSerializer};

    let backend = TestBackend::new();

    // Phase 1: Old deployment writes JSON + Gzip
    let old_cache = Cache::builder(backend.clone())
        .serializer(JsonSerializer)
        .compression(GzipCodec::default())
        .build()
        .unwrap();

    let rec1 = sample_record(1);
    old_cache.set("rec:1", &rec1, Ttl::Persist).await.unwrap();
    let old_entry = old_cache.inspect_raw("rec:1").await.unwrap().unwrap();
    assert_eq!(
        old_entry.header.unwrap(),
        Header::new(SerializerId::JSON, CodecId::GZIP)
    );

    // Phase 2: New deployment writes MsgPack + Zstd while decoding old JSON + Gzip
    let new_cache = Cache::builder(backend.clone())
        .serializer(MsgPackSerializer::default())
        .decode_serializer(JsonSerializer)
        .compression(ZstdCodec::default())
        .decode_compression(GzipCodec::default())
        .build()
        .unwrap();

    // Old key decodes seamlessly
    assert_eq!(
        new_cache.get::<Record>("rec:1").await.unwrap(),
        Some(rec1.clone())
    );

    // New writes use MsgPack + Zstd headers
    let rec2 = sample_record(2);
    new_cache.set("rec:2", &rec2, Ttl::Persist).await.unwrap();
    let new_entry = new_cache.inspect_raw("rec:2").await.unwrap().unwrap();
    assert_eq!(
        new_entry.header.unwrap(),
        Header::new(SerializerId::MSGPACK, CodecId::ZSTD)
    );
    assert_eq!(new_cache.get::<Record>("rec:2").await.unwrap(), Some(rec2));
}

#[cfg(all(
    feature = "custom-serializers",
    feature = "json",
    feature = "msgpack",
    feature = "zstd"
))]
#[tokio::test]
async fn migrate_from_custom_serializer_and_custom_codec() {
    use rediscache::BoxError;
    use rediscache::compression::{CustomCodec, ZstdCodec};
    use rediscache::serializer::{CustomSerializer, MsgPackSerializer};

    struct CustomJson200;
    impl CustomSerializer for CustomJson200 {
        fn format_id(&self) -> SerializerId {
            SerializerId::custom(200).unwrap()
        }
        fn name(&self) -> &'static str {
            "custom-json-200"
        }
        fn serialize_erased(
            &self,
            value: &dyn erased_serde::Serialize,
        ) -> Result<Vec<u8>, BoxError> {
            let mut buf = Vec::new();
            let mut ser = serde_json::Serializer::new(&mut buf);
            erased_serde::serialize(value, &mut ser)?;
            Ok(buf)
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

    let make_custom_codec = || {
        CustomCodec::new(
            CodecId::custom(210).unwrap(),
            "xor-210",
            |b| Ok(b.iter().map(|x| x ^ 0x5A).collect()),
            |b| Ok(b.iter().map(|x| x ^ 0x5A).collect()),
        )
    };

    let backend = TestBackend::new();

    // Old writer uses custom serializer 200 + custom codec 210
    let custom_writer = Cache::builder(backend.clone())
        .custom_serializer(CustomJson200)
        .compression(make_custom_codec())
        .build()
        .unwrap();

    let rec = sample_record(77);
    custom_writer
        .set("custom:77", &rec, Ttl::Persist)
        .await
        .unwrap();

    let raw = custom_writer
        .inspect_raw("custom:77")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        raw.header.unwrap(),
        Header::new(SerializerId::from_raw(200), CodecId::from_raw(210))
    );

    // Migrated cache writes MsgPack + Zstd, but registers custom 200 & 210 for decoding
    let migrated = Cache::builder(backend.clone())
        .serializer(MsgPackSerializer::default())
        .decode_custom_serializer(CustomJson200)
        .compression(ZstdCodec::default())
        .decode_compression(make_custom_codec())
        .build()
        .unwrap();

    assert_eq!(
        migrated.get::<Record>("custom:77").await.unwrap(),
        Some(rec.clone())
    );

    // New writes use MsgPack + Zstd
    let rec2 = sample_record(78);
    migrated
        .set("custom:78", &rec2, Ttl::Persist)
        .await
        .unwrap();
    let raw2 = migrated.inspect_raw("custom:78").await.unwrap().unwrap();
    assert_eq!(
        raw2.header.unwrap(),
        Header::new(SerializerId::MSGPACK, CodecId::ZSTD)
    );
}

#[cfg(all(feature = "msgpack", feature = "json"))]
#[tokio::test]
async fn unregistered_serializer_or_codec_returns_unsupported_error() {
    use rediscache::serializer::{JsonSerializer, MsgPackSerializer};

    let backend = TestBackend::new();

    // Write a JSON entry
    let json_cache = Cache::builder(backend.clone())
        .serializer(JsonSerializer)
        .build()
        .unwrap();
    json_cache
        .set("only-json", &sample_record(1), Ttl::Persist)
        .await
        .unwrap();

    // MsgPack-only cache cannot decode JSON
    let msgpack_only = Cache::builder(backend.clone())
        .serializer(MsgPackSerializer::default())
        .build()
        .unwrap();

    let err = msgpack_only.get::<Record>("only-json").await.unwrap_err();
    assert!(err.is_unsupported_format());
    assert!(matches!(err, Error::UnsupportedSerializer(2)));

    // Unregistered codec ID (e.g. 6 = Zstd not registered)
    let mut fake_zstd = Header::new(SerializerId::MSGPACK, CodecId::ZSTD)
        .encode()
        .to_vec();
    fake_zstd.extend_from_slice(b"not-real-zstd");
    backend.insert_raw("only-zstd", fake_zstd);

    let err = msgpack_only.get::<Record>("only-zstd").await.unwrap_err();
    assert!(err.is_unsupported_format());
    assert!(matches!(err, Error::UnsupportedCodec(6)));
}
