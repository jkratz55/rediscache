//! OpenTelemetry metrics instruments and recording helpers.

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};

/// Holds all OpenTelemetry metric instruments for a [`crate::Cache`] instance.
pub(crate) struct OtelMetrics {
    lookups: Counter<u64>,
    operation_duration: Histogram<f64>,
    serialization_duration: Histogram<f64>,
    serialization_errors: Counter<u64>,
    compression_duration: Histogram<f64>,
    compression_errors: Counter<u64>,
    value_size: Histogram<u64>,
    serialized_size: Histogram<u64>,
    decode_errors: Counter<u64>,
    base_attrs: Vec<KeyValue>,
}

impl OtelMetrics {
    pub(crate) fn new(meter: &Meter, base_attrs: Vec<KeyValue>) -> Self {
        Self {
            lookups: meter
                .u64_counter("cache.lookups")
                .with_unit("{lookup}")
                .with_description("Number of cache lookups broken down by hit/miss and operation")
                .build(),
            operation_duration: meter
                .f64_histogram("cache.operation.duration")
                .with_unit("s")
                .with_description("Total duration of cache operations in seconds")
                .build(),
            serialization_duration: meter
                .f64_histogram("cache.serialization.duration")
                .with_unit("s")
                .with_description("Duration of value serialization and deserialization in seconds")
                .build(),
            serialization_errors: meter
                .u64_counter("cache.serialization.errors")
                .with_unit("{error}")
                .with_description("Number of serialization and deserialization failures")
                .build(),
            compression_duration: meter
                .f64_histogram("cache.compression.duration")
                .with_unit("s")
                .with_description("Duration of payload compression and decompression in seconds")
                .build(),
            compression_errors: meter
                .u64_counter("cache.compression.errors")
                .with_unit("{error}")
                .with_description("Number of compression and decompression failures")
                .build(),
            value_size: meter
                .u64_histogram("cache.value.size")
                .with_unit("By")
                .with_description("Wire payload size in bytes including the 4-byte header")
                .build(),
            serialized_size: meter
                .u64_histogram("cache.value.serialized_size")
                .with_unit("By")
                .with_description("Uncompressed serialized payload size in bytes")
                .build(),
            decode_errors: meter
                .u64_counter("cache.decode.errors")
                .with_unit("{error}")
                .with_description("Number of decode pipeline errors by reason")
                .build(),
            base_attrs,
        }
    }

    /// Pass stack-allocated attributes directly when `base_attrs` is empty (zero heap allocation);
    /// otherwise combine with static `base_attrs` once.
    #[inline]
    fn with_attrs<const N: usize>(&self, extra: [KeyValue; N], f: impl FnOnce(&[KeyValue])) {
        if self.base_attrs.is_empty() {
            f(&extra);
        } else {
            let mut attrs = Vec::with_capacity(self.base_attrs.len() + N);
            attrs.extend_from_slice(&self.base_attrs);
            attrs.extend(extra);
            f(&attrs);
        }
    }

    pub(crate) fn record_lookup(&self, op: &'static str, hit: bool) {
        self.with_attrs(
            [
                KeyValue::new("cache.hit", hit),
                KeyValue::new("cache.operation", op),
            ],
            |attrs| self.lookups.add(1, attrs),
        );
    }

    pub(crate) fn record_operation_duration(
        &self,
        op: &'static str,
        status: &'static str,
        duration_secs: f64,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.operation", op),
                KeyValue::new("cache.status", status),
            ],
            |attrs| self.operation_duration.record(duration_secs, attrs),
        );
    }

    pub(crate) fn record_serialization_duration(
        &self,
        serializer: &'static str,
        direction: &'static str,
        duration_secs: f64,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.serializer", serializer),
                KeyValue::new("cache.direction", direction),
            ],
            |attrs| self.serialization_duration.record(duration_secs, attrs),
        );
    }

    pub(crate) fn record_serialization_error(
        &self,
        serializer: &'static str,
        direction: &'static str,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.serializer", serializer),
                KeyValue::new("cache.direction", direction),
            ],
            |attrs| self.serialization_errors.add(1, attrs),
        );
    }

    pub(crate) fn record_compression_duration(
        &self,
        codec: &'static str,
        direction: &'static str,
        duration_secs: f64,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.codec", codec),
                KeyValue::new("cache.direction", direction),
            ],
            |attrs| self.compression_duration.record(duration_secs, attrs),
        );
    }

    pub(crate) fn record_compression_error(
        &self,
        codec: &'static str,
        direction: &'static str,
        error_type: &'static str,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.codec", codec),
                KeyValue::new("cache.direction", direction),
                KeyValue::new("error.type", error_type),
            ],
            |attrs| self.compression_errors.add(1, attrs),
        );
    }

    pub(crate) fn record_value_size(
        &self,
        serializer: &'static str,
        codec: &'static str,
        direction: &'static str,
        size: u64,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.serializer", serializer),
                KeyValue::new("cache.codec", codec),
                KeyValue::new("cache.direction", direction),
            ],
            |attrs| self.value_size.record(size, attrs),
        );
    }

    pub(crate) fn record_serialized_size(
        &self,
        serializer: &'static str,
        direction: &'static str,
        size: u64,
    ) {
        self.with_attrs(
            [
                KeyValue::new("cache.serializer", serializer),
                KeyValue::new("cache.direction", direction),
            ],
            |attrs| self.serialized_size.record(size, attrs),
        );
    }

    pub(crate) fn record_decode_error(&self, reason: &'static str) {
        self.with_attrs([KeyValue::new("cache.decode.reason", reason)], |attrs| {
            self.decode_errors.add(1, attrs)
        });
    }
}
