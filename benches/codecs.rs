//! Criterion microbenchmarks comparing serializers and all 6 compression codecs
//! across small (128 B), medium (4 KiB), and large (128 KiB) payloads.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rediscache::compression::{
    CompressionCodec, FlateCodec, GzipCodec, Lz4Codec, NoCompression, S2Codec, S2Level,
    SnappyCodec, ZstdCodec,
};
use rediscache::serializer::{JsonSerializer, MsgPackSerializer};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BenchPayload {
    id: u64,
    tenant: String,
    active: bool,
    tags: Vec<String>,
    body: String,
}

fn make_payload(target_bytes: usize) -> BenchPayload {
    let chunk = "rediscache-benchmark-compressible-json-payload-0123456789 ";
    let repeat = (target_bytes / chunk.len()).max(1);
    let mut body = chunk.repeat(repeat);
    body.truncate(target_bytes);
    BenchPayload {
        id: 123_456_789,
        tenant: "acme-corp".to_string(),
        active: true,
        tags: vec!["cache".to_string(), "redis".to_string(), "rust".to_string()],
        body,
    }
}

fn bench_serializers(c: &mut Criterion) {
    let mut group = c.benchmark_group("serializers");
    let sizes = [
        ("128B", 128usize),
        ("4KiB", 4 * 1024),
        ("128KiB", 128 * 1024),
    ];

    let msgpack_named = MsgPackSerializer::default();
    let msgpack_compact = MsgPackSerializer::compact();
    let json = JsonSerializer;

    for (label, size) in sizes {
        let payload = make_payload(size);
        group.throughput(Throughput::Bytes(size as u64));

        group.bench_with_input(
            BenchmarkId::new("msgpack_named_roundtrip", label),
            &payload,
            |b, p| {
                b.iter(|| {
                    let bytes = msgpack_named.serialize(black_box(p)).unwrap();
                    let decoded: BenchPayload =
                        msgpack_named.deserialize(black_box(&bytes)).unwrap();
                    black_box(decoded)
                });
            },
        );

        group.bench_with_input(
            BenchmarkId::new("msgpack_compact_roundtrip", label),
            &payload,
            |b, p| {
                b.iter(|| {
                    let bytes = msgpack_compact.serialize(black_box(p)).unwrap();
                    let decoded: BenchPayload =
                        msgpack_compact.deserialize(black_box(&bytes)).unwrap();
                    black_box(decoded)
                });
            },
        );

        group.bench_with_input(
            BenchmarkId::new("json_roundtrip", label),
            &payload,
            |b, p| {
                b.iter(|| {
                    let bytes = json.serialize(black_box(p)).unwrap();
                    let decoded: BenchPayload = json.deserialize(black_box(&bytes)).unwrap();
                    black_box(decoded)
                });
            },
        );
    }

    group.finish();
}

fn bench_compression_codecs(c: &mut Criterion) {
    let mut group = c.benchmark_group("compression_codecs");
    let sizes = [
        ("128B", 128usize),
        ("4KiB", 4 * 1024),
        ("128KiB", 128 * 1024),
    ];
    let msgpack = MsgPackSerializer::default();

    let codecs: Vec<(&'static str, Box<dyn CompressionCodec>)> = vec![
        ("none", Box::new(NoCompression)),
        ("flate", Box::new(FlateCodec::default())),
        ("gzip", Box::new(GzipCodec::default())),
        ("lz4", Box::new(Lz4Codec::default())),
        ("s2_default", Box::new(S2Codec::new(S2Level::Default))),
        ("snappy", Box::new(SnappyCodec::default())),
        ("zstd_3", Box::new(ZstdCodec::new(3).unwrap())),
    ];

    for (label, size) in sizes {
        let payload = make_payload(size);
        let serialized = msgpack.serialize(&payload).unwrap();
        group.throughput(Throughput::Bytes(serialized.len() as u64));

        for (codec_name, codec) in &codecs {
            group.bench_with_input(
                BenchmarkId::new(format!("{codec_name}_roundtrip"), label),
                &serialized,
                |b, data| {
                    b.iter(|| {
                        let compressed = codec.compress(black_box(data)).unwrap();
                        let decompressed = codec.decompress(black_box(&compressed)).unwrap();
                        black_box(decompressed)
                    });
                },
            );
        }
    }

    group.finish();
}

criterion_group!(benches, bench_serializers, bench_compression_codecs);
criterion_main!(benches);
