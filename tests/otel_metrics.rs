//! OpenTelemetry metrics and tracing span verification using in-memory SDK exporters.

#![cfg(all(feature = "otel", any(feature = "msgpack", feature = "json")))]

mod common;

use common::TestBackend;
use opentelemetry::trace::Status;
use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use rediscache::otel::OtelConfig;
use rediscache::{Cache, CodecId, Header, SerializerId, Ttl};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Item {
    id: u64,
    body: String,
}

fn find_u64_sum(
    metrics: &[ResourceMetrics],
    name: &str,
    expected_attrs: &[(&str, Value)],
) -> Option<u64> {
    for rm in metrics {
        for sm in rm.scope_metrics() {
            for m in sm.metrics() {
                if m.name() != name {
                    continue;
                }
                if let AggregatedMetrics::U64(MetricData::Sum(sum)) = m.data() {
                    for dp in sum.data_points() {
                        let attrs: Vec<&KeyValue> = dp.attributes().collect();
                        if expected_attrs.iter().all(|(k, v)| {
                            attrs
                                .iter()
                                .any(|kv| kv.key.as_str() == *k && kv.value == *v)
                        }) {
                            return Some(dp.value());
                        }
                    }
                }
            }
        }
    }
    None
}

fn find_u64_histogram_sum_and_count(
    metrics: &[ResourceMetrics],
    name: &str,
    expected_attrs: &[(&str, Value)],
) -> Option<(u64, u64)> {
    for rm in metrics {
        for sm in rm.scope_metrics() {
            for m in sm.metrics() {
                if m.name() != name {
                    continue;
                }
                if let AggregatedMetrics::U64(MetricData::Histogram(hist)) = m.data() {
                    for dp in hist.data_points() {
                        let attrs: Vec<&KeyValue> = dp.attributes().collect();
                        if expected_attrs.iter().all(|(k, v)| {
                            attrs
                                .iter()
                                .any(|kv| kv.key.as_str() == *k && kv.value == *v)
                        }) {
                            return Some((dp.sum(), dp.count()));
                        }
                    }
                }
            }
        }
    }
    None
}

fn find_f64_histogram_count(
    metrics: &[ResourceMetrics],
    name: &str,
    expected_attrs: &[(&str, Value)],
) -> Option<u64> {
    for rm in metrics {
        for sm in rm.scope_metrics() {
            for m in sm.metrics() {
                if m.name() != name {
                    continue;
                }
                if let AggregatedMetrics::F64(MetricData::Histogram(hist)) = m.data() {
                    for dp in hist.data_points() {
                        let attrs: Vec<&KeyValue> = dp.attributes().collect();
                        if expected_attrs.iter().all(|(k, v)| {
                            attrs
                                .iter()
                                .any(|kv| kv.key.as_str() == *k && kv.value == *v)
                        }) {
                            return Some(dp.count());
                        }
                    }
                }
            }
        }
    }
    None
}

#[tokio::test]
async fn otel_records_lookups_durations_sizes_decode_errors_and_spans() {
    let metric_exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(metric_exporter.clone()).build())
        .build();

    let span_exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();

    let backend = TestBackend::new();
    let otel_cfg = OtelConfig::default()
        .with_meter_provider(meter_provider.clone())
        .with_tracer_provider(tracer_provider.clone())
        .with_attributes([KeyValue::new("cache.name", "users")]);

    let builder = Cache::builder(backend.clone()).otel(otel_cfg);

    #[cfg(feature = "msgpack")]
    let expected_serializer = "msgpack";
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let (builder, expected_serializer) = (
        builder.serializer(rediscache::serializer::JsonSerializer),
        "json",
    );

    #[cfg(feature = "zstd")]
    let (builder, expected_codec) = (
        builder
            .compression(rediscache::compression::ZstdCodec::default().with_max_decoded_size(2048)),
        "zstd",
    );
    #[cfg(not(feature = "zstd"))]
    let expected_codec = "none";

    let cache = builder.build().unwrap();

    // 1. Miss on get
    assert_eq!(cache.get::<Item>("missing").await.unwrap(), None);

    // 2. Set compressible payload + Hit on get
    let item = Item {
        id: 1,
        body: "compressible-otel-payload-".repeat(40),
    };
    cache.set("item:1", &item, Ttl::Persist).await.unwrap();
    assert_eq!(cache.get::<Item>("item:1").await.unwrap(), Some(item));

    // 3. Decode error: invalid header
    backend.insert_raw("bad-hdr", b"not-a-header".to_vec());
    assert!(
        cache
            .get::<Item>("bad-hdr")
            .await
            .unwrap_err()
            .is_invalid_header()
    );

    // 4. Decode error: unsupported format (unregistered serializer 250)
    let mut unsup = Header::new(SerializerId::from_raw(250), CodecId::NONE)
        .encode()
        .to_vec();
    unsup.extend_from_slice(b"{}");
    backend.insert_raw("unsup", unsup);
    assert!(
        cache
            .get::<Item>("unsup")
            .await
            .unwrap_err()
            .is_unsupported_format()
    );

    // 5. Decode error: size_limit (when zstd feature is enabled)
    #[cfg(feature = "zstd")]
    {
        use rediscache::compression::{CompressionCodec, ZstdCodec};
        let big_plain = vec![b'Z'; 4096];
        let compressed = ZstdCodec::default().compress(&big_plain).unwrap();
        let mut wire = Header::new(
            #[cfg(feature = "msgpack")]
            SerializerId::MSGPACK,
            #[cfg(all(not(feature = "msgpack"), feature = "json"))]
            SerializerId::JSON,
            CodecId::ZSTD,
        )
        .encode()
        .to_vec();
        wire.extend_from_slice(&compressed);
        backend.insert_raw("bomb", wire);
        assert!(
            cache
                .get::<Item>("bomb")
                .await
                .unwrap_err()
                .is_max_decoded_size_exceeded()
        );
    }

    meter_provider.force_flush().unwrap();
    let metrics = metric_exporter.get_finished_metrics().unwrap();

    // Verify lookups (miss & hit) with custom attribute
    assert_eq!(
        find_u64_sum(
            &metrics,
            "cache.lookups",
            &[
                ("cache.hit", Value::Bool(false)),
                ("cache.operation", Value::from("get")),
                ("cache.name", Value::from("users")),
            ],
        ),
        Some(1)
    );
    let expected_hits = if cfg!(feature = "zstd") { 4 } else { 3 };
    assert_eq!(
        find_u64_sum(
            &metrics,
            "cache.lookups",
            &[
                ("cache.hit", Value::Bool(true)),
                ("cache.operation", Value::from("get")),
                ("cache.name", Value::from("users")),
            ],
        ),
        Some(expected_hits)
    );

    // Verify serialization duration recorded for encode and decode
    assert_eq!(
        find_f64_histogram_count(
            &metrics,
            "cache.serialization.duration",
            &[
                ("cache.serializer", Value::from(expected_serializer)),
                ("cache.direction", Value::from("encode")),
                ("cache.name", Value::from("users")),
            ],
        ),
        Some(1)
    );
    assert_eq!(
        find_f64_histogram_count(
            &metrics,
            "cache.serialization.duration",
            &[
                ("cache.serializer", Value::from(expected_serializer)),
                ("cache.direction", Value::from("decode")),
                ("cache.name", Value::from("users")),
            ],
        ),
        Some(1)
    );

    // Verify value.size vs value.serialized_size (and compression duration when compressed)
    let (wire_sum, wire_count) = find_u64_histogram_sum_and_count(
        &metrics,
        "cache.value.size",
        &[
            ("cache.serializer", Value::from(expected_serializer)),
            ("cache.codec", Value::from(expected_codec)),
            ("cache.direction", Value::from("write")),
        ],
    )
    .expect("cache.value.size write metric missing");
    assert_eq!(wire_count, 1);

    let (ser_sum, ser_count) = find_u64_histogram_sum_and_count(
        &metrics,
        "cache.value.serialized_size",
        &[
            ("cache.serializer", Value::from(expected_serializer)),
            ("cache.direction", Value::from("write")),
        ],
    )
    .expect("cache.value.serialized_size write metric missing");
    assert_eq!(ser_count, 1);

    #[cfg(feature = "zstd")]
    {
        assert!(
            wire_sum < ser_sum,
            "compressed wire size ({wire_sum}) should be smaller than serialized size ({ser_sum})"
        );
        assert_eq!(
            find_f64_histogram_count(
                &metrics,
                "cache.compression.duration",
                &[
                    ("cache.codec", Value::from("zstd")),
                    ("cache.direction", Value::from("compress")),
                ],
            ),
            Some(1)
        );
        assert_eq!(
            find_f64_histogram_count(
                &metrics,
                "cache.compression.duration",
                &[
                    ("cache.codec", Value::from("zstd")),
                    ("cache.direction", Value::from("decompress")),
                ],
            ),
            Some(2) // item:1 hit + bomb attempt
        );
        assert_eq!(
            find_u64_sum(
                &metrics,
                "cache.decode.errors",
                &[("cache.decode.reason", Value::from("size_limit"))],
            ),
            Some(1)
        );
        assert_eq!(
            find_u64_sum(
                &metrics,
                "cache.compression.errors",
                &[
                    ("cache.codec", Value::from("zstd")),
                    ("cache.direction", Value::from("decompress")),
                    ("error.type", Value::from("size_limit")),
                ],
            ),
            Some(1)
        );
    }

    #[cfg(not(feature = "zstd"))]
    assert_eq!(wire_sum, ser_sum + 4);

    // Verify decode errors for invalid & unsupported_format
    assert_eq!(
        find_u64_sum(
            &metrics,
            "cache.decode.errors",
            &[("cache.decode.reason", Value::from("invalid"))],
        ),
        Some(1)
    );
    assert_eq!(
        find_u64_sum(
            &metrics,
            "cache.decode.errors",
            &[("cache.decode.reason", Value::from("unsupported_format"))],
        ),
        Some(1)
    );

    // Verify spans: custom attributes present, cache.key OMITTED by default, error status recorded
    let spans = span_exporter.get_finished_spans().unwrap();
    assert!(!spans.is_empty());

    let set_span = spans
        .iter()
        .find(|s| s.name == "cache.set")
        .expect("cache.set span missing");
    assert!(
        set_span
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == "cache.name" && kv.value == Value::from("users"))
    );
    assert!(
        !set_span
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == "cache.key"),
        "cache.key must not be recorded when record_keys_in_spans is false"
    );

    let err_span = spans
        .iter()
        .find(|s| s.name == "cache.get" && matches!(s.status, Status::Error { .. }))
        .expect("expected error status on failed cache.get span");
    assert!(!err_span.events.is_empty());
}

#[tokio::test]
async fn otel_records_cache_key_when_record_keys_in_spans_enabled() {
    let span_exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();

    let backend = TestBackend::new();
    let otel_cfg = OtelConfig::default()
        .with_tracer_provider(tracer_provider)
        .with_metrics_enabled(false)
        .with_record_keys_in_spans(true);

    let builder = Cache::builder(backend).otel(otel_cfg);
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    let cache = builder.build().unwrap();

    cache
        .set("secret:key:123", &42u32, Ttl::Persist)
        .await
        .unwrap();

    let spans = span_exporter.get_finished_spans().unwrap();
    let set_span = spans
        .iter()
        .find(|s| s.name == "cache.set")
        .expect("cache.set span missing");
    assert!(
        set_span
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == "cache.key" && kv.value == Value::from("secret:key:123")),
        "expected cache.key attribute when record_keys_in_spans is true"
    );
}

#[tokio::test]
async fn otel_records_cancelled_operation_and_propagates_parent_context() {
    use opentelemetry::trace::TraceContextExt;
    use rediscache::{BackendError, RawTtl, RedisBackend, SetCondition};
    use std::time::Duration;

    #[derive(Clone)]
    struct SlowAndInspectingBackend {
        stall: bool,
        saw_valid_parent_span: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl RedisBackend for SlowAndInspectingBackend {
        async fn get_bytes(&self, _key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            let cx = opentelemetry::Context::current();
            if cx.span().span_context().is_valid() {
                self.saw_valid_parent_span
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            if self.stall {
                std::future::pending::<()>().await;
            }
            Ok(None)
        }
        async fn get_ex_bytes(&self, _: &str, _: RawTtl) -> Result<Option<Vec<u8>>, BackendError> {
            Ok(None)
        }
        async fn get_del_bytes(&self, _: &str) -> Result<Option<Vec<u8>>, BackendError> {
            Ok(None)
        }
        async fn mget_bytes(&self, _: &[String]) -> Result<Vec<Option<Vec<u8>>>, BackendError> {
            Ok(Vec::new())
        }
        async fn set_bytes(
            &self,
            _: &str,
            _: &[u8],
            _: RawTtl,
            _: SetCondition,
        ) -> Result<bool, BackendError> {
            Ok(true)
        }
        async fn mset_bytes(&self, _: &[(String, Vec<u8>)]) -> Result<(), BackendError> {
            Ok(())
        }
        async fn mset_with_ttl_bytes(
            &self,
            _: &[(String, Vec<u8>)],
            _: RawTtl,
        ) -> Result<(), BackendError> {
            Ok(())
        }
        async fn del_keys(&self, _: &[String]) -> Result<u64, BackendError> {
            Ok(0)
        }
        async fn exists_key(&self, _: &str) -> Result<bool, BackendError> {
            Ok(false)
        }
        async fn pexpire_key(&self, _: &str, _: u64) -> Result<bool, BackendError> {
            Ok(false)
        }
        async fn persist_key(&self, _: &str) -> Result<bool, BackendError> {
            Ok(false)
        }
        async fn pttl_key(&self, _: &str) -> Result<i64, BackendError> {
            Ok(-2)
        }
    }

    let metric_exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(metric_exporter.clone()).build())
        .build();

    let span_exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();

    // Intentionally leave base_attrs empty to exercise the zero-allocation metric fast path
    let otel_cfg = OtelConfig::default()
        .with_meter_provider(meter_provider.clone())
        .with_tracer_provider(tracer_provider);
    assert!(format!("{otel_cfg:?}").contains("OtelConfig"));

    let saw_parent = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let backend = SlowAndInspectingBackend {
        stall: true,
        saw_valid_parent_span: saw_parent.clone(),
    };
    let builder = Cache::builder(backend).otel(otel_cfg);
    #[cfg(all(not(feature = "msgpack"), feature = "json"))]
    let builder = builder.serializer(rediscache::serializer::JsonSerializer);
    let cache = builder.build().unwrap();

    // Cancel future mid-flight via timeout
    let timed_out = tokio::time::timeout(Duration::from_millis(15), cache.get::<String>("k")).await;
    assert!(timed_out.is_err());

    // Backend observed active OTel parent span context
    assert!(saw_parent.load(std::sync::atomic::Ordering::SeqCst));

    // Metrics recorded cache.status = "cancelled"
    meter_provider.force_flush().unwrap();
    let metrics = metric_exporter.get_finished_metrics().unwrap();
    assert_eq!(
        find_f64_histogram_count(
            &metrics,
            "cache.operation.duration",
            &[
                ("cache.operation", Value::from("get")),
                ("cache.status", Value::from("cancelled")),
            ],
        ),
        Some(1)
    );

    // Span ended with Error("cancelled")
    let spans = span_exporter.get_finished_spans().unwrap();
    let cancelled_span = spans
        .iter()
        .find(|s| s.name == "cache.get")
        .expect("cancelled cache.get span should be ended on drop");
    assert!(matches!(
        &cancelled_span.status,
        Status::Error { description } if description == "cancelled"
    ));
}
