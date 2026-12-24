//! OpenTelemetry metrics and tracing spans example using in-memory SDK exporters.
//!
//! Runs completely in memory (no Redis server or OTLP collector required):
//! ```bash
//! cargo run --example otel --all-features
//! ```

use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use rediscache::backend::InMemoryBackend;
use rediscache::compression::ZstdCodec;
use rediscache::otel::OtelConfig;
use rediscache::serializer::MsgPackSerializer;
use rediscache::{Cache, Ttl};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct Product {
    sku: String,
    description: String,
    price_cents: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Set up OpenTelemetry SDK metric & trace providers with in-memory exporters
    let metric_exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(metric_exporter.clone()).build())
        .build();

    let span_exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();

    let otel = OtelConfig::default()
        .with_meter_provider(meter_provider.clone())
        .with_tracer_provider(tracer_provider.clone())
        .with_attributes([KeyValue::new("cache.name", "catalog")]);

    let store = InMemoryBackend::new();
    let cache = Cache::builder(store.clone())
        .serializer(MsgPackSerializer::default())
        .compression(ZstdCodec::new(3)?)
        .otel(otel)
        .build()?;

    // 1. Cache miss
    let _miss: Option<Product> = cache.get("sku:missing").await?;

    // 2. Write + cache hit
    let product = Product {
        sku: "WIDGET-42".to_string(),
        description: "High-throughput compressible catalog description. ".repeat(20),
        price_cents: 1999,
    };
    cache.set("sku:widget-42", &product, Ttl::Persist).await?;
    let hit: Option<Product> = cache.get("sku:widget-42").await?;
    println!("Cache hit: sku={}", hit.unwrap().sku);

    // 3. Trigger a decode error (missing 4-byte wire header)
    store.insert_raw("sku:corrupt", b"raw-unheadered-bytes".to_vec());
    let err = cache.get::<Product>("sku:corrupt").await.unwrap_err();
    println!("Expected decode error: {err}");

    // Flush and inspect recorded metrics
    meter_provider.force_flush()?;
    let resource_metrics = metric_exporter.get_finished_metrics()?;
    println!("\nRecorded OpenTelemetry metrics:");
    for rm in &resource_metrics {
        for sm in rm.scope_metrics() {
            for metric in sm.metrics() {
                println!(
                    "  - {} (unit: {}, scope: {} {})",
                    metric.name(),
                    metric.unit(),
                    sm.scope().name(),
                    sm.scope().version().unwrap_or_default()
                );
            }
        }
    }

    // Inspect recorded spans
    let spans = span_exporter.get_finished_spans()?;
    println!("\nRecorded OpenTelemetry spans ({}):", spans.len());
    for span in &spans {
        println!(
            "  - {} [status={:?}, attrs={}]",
            span.name,
            span.status,
            span.attributes.len()
        );
    }

    Ok(())
}
