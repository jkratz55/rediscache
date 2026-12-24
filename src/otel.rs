//! OpenTelemetry metrics and tracing configuration and observer hooks.
//!
//! Enable the `otel` Cargo feature to configure [`OtelConfig`] via
//! [`crate::CacheBuilder::otel`]. Optionally enable the `tracing` feature to emit
//! `tracing` crate spans independently of OpenTelemetry.

#[cfg(feature = "otel")]
pub(crate) mod metrics;
#[cfg(any(feature = "otel", feature = "tracing"))]
pub(crate) mod tracing_bridge;

#[cfg(feature = "otel")]
use std::fmt;
use std::future::Future;
#[cfg(feature = "otel")]
use std::sync::Arc;
#[cfg(feature = "otel")]
use std::time::Instant;

#[cfg(feature = "otel")]
use opentelemetry::global::{BoxedTracer, ObjectSafeTracerProvider};
#[cfg(feature = "otel")]
use opentelemetry::metrics::MeterProvider;
#[cfg(feature = "otel")]
use opentelemetry::trace::{FutureExt as OtelFutureExt, Status, TraceContextExt};
#[cfg(feature = "otel")]
use opentelemetry::{Context, InstrumentationScope, KeyValue};

use crate::error::Error;

/// Configuration for OpenTelemetry metrics and tracing spans on a [`crate::Cache`].
#[cfg(feature = "otel")]
#[derive(Clone)]
pub struct OtelConfig {
    meter_provider: Option<Arc<dyn MeterProvider + Send + Sync>>,
    tracer_provider: Option<Arc<dyn ObjectSafeTracerProvider + Send + Sync>>,
    metrics_enabled: bool,
    tracing_enabled: bool,
    record_keys_in_spans: bool,
    attributes: Vec<KeyValue>,
}

#[cfg(feature = "otel")]
impl fmt::Debug for OtelConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OtelConfig")
            .field("custom_meter_provider", &self.meter_provider.is_some())
            .field("custom_tracer_provider", &self.tracer_provider.is_some())
            .field("metrics_enabled", &self.metrics_enabled)
            .field("tracing_enabled", &self.tracing_enabled)
            .field("record_keys_in_spans", &self.record_keys_in_spans)
            .field("attributes", &self.attributes)
            .finish()
    }
}

#[cfg(feature = "otel")]
impl Default for OtelConfig {
    fn default() -> Self {
        Self {
            meter_provider: None,
            tracer_provider: None,
            metrics_enabled: true,
            tracing_enabled: true,
            record_keys_in_spans: false,
            attributes: Vec::new(),
        }
    }
}

#[cfg(feature = "otel")]
impl OtelConfig {
    /// Create a default [`OtelConfig`] (metrics enabled, tracing enabled, keys omitted from spans,
    /// using the global OTel meter and tracer providers).
    pub fn new() -> Self {
        Self::default()
    }

    /// Use a custom [`MeterProvider`] instead of `opentelemetry::global::meter_provider()`.
    pub fn with_meter_provider(
        mut self,
        provider: impl MeterProvider + Send + Sync + 'static,
    ) -> Self {
        self.meter_provider = Some(Arc::new(provider));
        self
    }

    /// Use a custom [`opentelemetry::trace::TracerProvider`] instead of
    /// `opentelemetry::global::tracer_provider()`.
    pub fn with_tracer_provider(
        mut self,
        provider: impl ObjectSafeTracerProvider + Send + Sync + 'static,
    ) -> Self {
        self.tracer_provider = Some(Arc::new(provider));
        self
    }

    /// Enable or disable OpenTelemetry metrics recording (default: `true`).
    pub fn with_metrics_enabled(mut self, enabled: bool) -> Self {
        self.metrics_enabled = enabled;
        self
    }

    /// Enable or disable OpenTelemetry tracing spans (default: `true`).
    pub fn with_tracing_enabled(mut self, enabled: bool) -> Self {
        self.tracing_enabled = enabled;
        self
    }

    /// Record cache key names as span attributes (`cache.key`).
    ///
    /// Default: `false` (protects against PII leaks and high-cardinality span bloat).
    pub fn with_record_keys_in_spans(mut self, enabled: bool) -> Self {
        self.record_keys_in_spans = enabled;
        self
    }

    /// Attach static attributes to every recorded metric and span (e.g., `cache.name = "users"`).
    pub fn with_attributes(mut self, attrs: impl IntoIterator<Item = KeyValue>) -> Self {
        self.attributes.extend(attrs);
        self
    }

    pub(crate) fn build_observer(self) -> Observer {
        if !self.metrics_enabled && !self.tracing_enabled {
            return Observer::Noop;
        }

        let scope = InstrumentationScope::builder("rediscache")
            .with_version(env!("CARGO_PKG_VERSION"))
            .build();

        let metrics = if self.metrics_enabled {
            let meter = match &self.meter_provider {
                Some(provider) => provider.meter_with_scope(scope.clone()),
                None => opentelemetry::global::meter_with_scope(scope.clone()),
            };
            Some(metrics::OtelMetrics::new(&meter, self.attributes.clone()))
        } else {
            None
        };

        let tracer = if self.tracing_enabled {
            let boxed = match &self.tracer_provider {
                Some(provider) => BoxedTracer::new(provider.boxed_tracer(scope)),
                None => opentelemetry::global::tracer_with_scope(scope),
            };
            Some(boxed)
        } else {
            None
        };

        Observer::Otel(Arc::new(OtelObserver {
            metrics,
            tracer,
            record_keys_in_spans: self.record_keys_in_spans,
            base_attrs: self.attributes,
        }))
    }
}

#[cfg(feature = "otel")]
pub(crate) struct OtelObserver {
    metrics: Option<metrics::OtelMetrics>,
    tracer: Option<BoxedTracer>,
    record_keys_in_spans: bool,
    base_attrs: Vec<KeyValue>,
}

/// Internal observer facade attached to [`crate::Cache`].
///
/// Defaults to [`Observer::Noop`], incurring zero `Instant::now()` syscalls or allocations
/// when OpenTelemetry is not configured.
#[derive(Clone, Default)]
pub(crate) enum Observer {
    #[default]
    Noop,
    #[cfg(feature = "otel")]
    Otel(Arc<OtelObserver>),
}

/// Per-operation guard that tracks duration, span attributes, and cancellation via [`Drop`].
pub(crate) struct OpGuard {
    #[cfg(feature = "otel")]
    op: &'static str,
    #[cfg(feature = "otel")]
    start: Option<Instant>,
    #[cfg(feature = "otel")]
    otel: Option<Arc<OtelObserver>>,
    #[cfg(feature = "otel")]
    otel_cx: Option<Context>,
    #[cfg(feature = "tracing")]
    tracing_span: tracing::Span,
    #[cfg(any(feature = "otel", feature = "tracing"))]
    finished: bool,
}

impl Observer {
    #[inline]
    pub(crate) fn is_active(&self) -> bool {
        match self {
            Self::Noop => false,
            #[cfg(feature = "otel")]
            Self::Otel(obs) => obs.metrics.is_some(),
        }
    }

    #[inline]
    pub(crate) fn start_operation(
        &self,
        op: &'static str,
        key: Option<&str>,
        key_count: Option<usize>,
    ) -> OpGuard {
        #[cfg(not(any(feature = "otel", feature = "tracing")))]
        let _ = (op, key, key_count);

        #[cfg(all(feature = "tracing", not(feature = "otel")))]
        let _ = key;

        #[cfg(feature = "otel")]
        let (start, otel, otel_cx) = match self {
            Self::Noop => (None, None, None),
            Self::Otel(obs) => {
                let start = obs.metrics.as_ref().map(|_| Instant::now());
                let cx = obs.tracer.as_ref().map(|tracer| {
                    let span = tracing_bridge::start_otel_span(
                        tracer,
                        op,
                        key,
                        key_count,
                        obs.record_keys_in_spans,
                        &obs.base_attrs,
                    );
                    Context::current_with_span(span)
                });
                (start, Some(obs.clone()), cx)
            }
        };

        OpGuard {
            #[cfg(feature = "otel")]
            op,
            #[cfg(feature = "otel")]
            start,
            #[cfg(feature = "otel")]
            otel,
            #[cfg(feature = "otel")]
            otel_cx,
            #[cfg(feature = "tracing")]
            tracing_span: tracing_bridge::start_tracing_span(op, key_count),
            #[cfg(any(feature = "otel", feature = "tracing"))]
            finished: false,
        }
    }

    /// Execute an async cache operation with proper async span propagation for both
    /// `tracing::Instrument` (when `feature = "tracing"`) and OpenTelemetry `Context`
    /// (when `feature = "otel"`), plus cancellation tracking via [`OpGuard`]'s `Drop` impl.
    pub(crate) async fn observe<F, Fut, T>(
        &self,
        op: &'static str,
        key: Option<&str>,
        key_count: Option<usize>,
        f: F,
    ) -> T
    where
        F: FnOnce(OpGuard) -> Fut,
        Fut: Future<Output = T>,
    {
        let guard = self.start_operation(op, key, key_count);

        #[cfg(feature = "tracing")]
        let tracing_span = guard.tracing_span.clone();

        #[cfg(feature = "otel")]
        let otel_cx = guard.otel_cx.clone();

        let fut = f(guard);

        #[cfg(feature = "tracing")]
        let fut = tracing::Instrument::instrument(fut, tracing_span);

        #[cfg(feature = "otel")]
        {
            if let Some(cx) = otel_cx {
                fut.with_context(cx).await
            } else {
                fut.await
            }
        }

        #[cfg(not(feature = "otel"))]
        {
            fut.await
        }
    }

    #[inline]
    pub(crate) fn record_lookup(&self, op: &'static str, hit: bool) {
        #[cfg(not(feature = "otel"))]
        let _ = (op, hit);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_lookup(op, hit);
        }
    }

    #[inline]
    pub(crate) fn record_serialization_duration(
        &self,
        serializer: &'static str,
        direction: &'static str,
        duration_secs: f64,
    ) {
        #[cfg(not(feature = "otel"))]
        let _ = (serializer, direction, duration_secs);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_serialization_duration(serializer, direction, duration_secs);
        }
    }

    #[inline]
    pub(crate) fn record_serialization_error(
        &self,
        serializer: &'static str,
        direction: &'static str,
    ) {
        #[cfg(not(feature = "otel"))]
        let _ = (serializer, direction);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_serialization_error(serializer, direction);
        }
    }

    #[inline]
    pub(crate) fn record_compression_duration(
        &self,
        codec: &'static str,
        direction: &'static str,
        duration_secs: f64,
    ) {
        #[cfg(not(feature = "otel"))]
        let _ = (codec, direction, duration_secs);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_compression_duration(codec, direction, duration_secs);
        }
    }

    #[inline]
    pub(crate) fn record_compression_error(
        &self,
        codec: &'static str,
        direction: &'static str,
        error_type: &'static str,
    ) {
        #[cfg(not(feature = "otel"))]
        let _ = (codec, direction, error_type);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_compression_error(codec, direction, error_type);
        }
    }

    #[inline]
    pub(crate) fn record_value_size(
        &self,
        serializer: &'static str,
        codec: &'static str,
        direction: &'static str,
        size: u64,
    ) {
        #[cfg(not(feature = "otel"))]
        let _ = (serializer, codec, direction, size);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_value_size(serializer, codec, direction, size);
        }
    }

    #[inline]
    pub(crate) fn record_serialized_size(
        &self,
        serializer: &'static str,
        direction: &'static str,
        size: u64,
    ) {
        #[cfg(not(feature = "otel"))]
        let _ = (serializer, direction, size);

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_serialized_size(serializer, direction, size);
        }
    }

    #[inline]
    pub(crate) fn record_decode_error(&self, reason: &'static str) {
        #[cfg(not(feature = "otel"))]
        let _ = reason;

        #[cfg(feature = "otel")]
        if let Self::Otel(obs) = self
            && let Some(m) = &obs.metrics
        {
            m.record_decode_error(reason);
        }
    }
}

impl OpGuard {
    #[inline]
    pub(crate) fn set_serializer(&mut self, serializer: &'static str) {
        #[cfg(not(any(feature = "otel", feature = "tracing")))]
        let _ = serializer;

        #[cfg(feature = "otel")]
        if let Some(cx) = &self.otel_cx {
            cx.span()
                .set_attribute(KeyValue::new("cache.serializer", serializer));
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.serializer", serializer);
    }

    #[inline]
    pub(crate) fn set_codec(&mut self, codec: &'static str) {
        #[cfg(not(any(feature = "otel", feature = "tracing")))]
        let _ = codec;

        #[cfg(feature = "otel")]
        if let Some(cx) = &self.otel_cx {
            cx.span().set_attribute(KeyValue::new("cache.codec", codec));
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.codec", codec);
    }

    #[inline]
    pub(crate) fn set_hit(&mut self, hit: bool) {
        #[cfg(not(any(feature = "otel", feature = "tracing")))]
        let _ = hit;

        #[cfg(feature = "otel")]
        if let Some(cx) = &self.otel_cx {
            cx.span().set_attribute(KeyValue::new("cache.hit", hit));
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.hit", hit);
    }

    #[inline]
    pub(crate) fn set_key_count(&mut self, count: usize) {
        #[cfg(not(any(feature = "otel", feature = "tracing")))]
        let _ = count;

        #[cfg(feature = "otel")]
        if let Some(cx) = &self.otel_cx {
            cx.span()
                .set_attribute(KeyValue::new("cache.key_count", count as i64));
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.key_count", count as u64);
    }

    #[inline]
    pub(crate) fn set_value_sizes(&mut self, wire_size: u64, serialized_size: u64) {
        #[cfg(not(any(feature = "otel", feature = "tracing")))]
        let _ = (wire_size, serialized_size);

        #[cfg(feature = "otel")]
        if let Some(cx) = &self.otel_cx {
            let span = cx.span();
            span.set_attribute(KeyValue::new("cache.value.size", wire_size as i64));
            span.set_attribute(KeyValue::new(
                "cache.value.serialized_size",
                serialized_size as i64,
            ));
        }
        #[cfg(feature = "tracing")]
        {
            self.tracing_span.record("cache.value.size", wire_size);
            self.tracing_span
                .record("cache.value.serialized_size", serialized_size);
        }
    }

    #[inline]
    #[allow(unused_mut)]
    pub(crate) fn finish_ok(mut self) {
        #[cfg(any(feature = "otel", feature = "tracing"))]
        {
            self.finished = true;
        }
        #[cfg(feature = "otel")]
        {
            if let (Some(start), Some(obs)) = (self.start.take(), &self.otel)
                && let Some(m) = &obs.metrics
            {
                m.record_operation_duration(self.op, "ok", start.elapsed().as_secs_f64());
            }
            if let Some(cx) = self.otel_cx.take() {
                cx.span().end();
            }
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.status", "ok");
    }

    #[inline]
    #[allow(unused_mut)]
    pub(crate) fn finish_err(mut self, err: &Error) {
        #[cfg(not(feature = "otel"))]
        let _ = err;

        #[cfg(any(feature = "otel", feature = "tracing"))]
        {
            self.finished = true;
        }
        #[cfg(feature = "otel")]
        {
            if let (Some(start), Some(obs)) = (self.start.take(), &self.otel)
                && let Some(m) = &obs.metrics
            {
                m.record_operation_duration(self.op, "error", start.elapsed().as_secs_f64());
            }
            if let Some(cx) = self.otel_cx.take() {
                tracing_bridge::record_span_error(cx.span(), err);
                cx.span().end();
            }
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.status", "error");
    }
}

#[cfg(any(feature = "otel", feature = "tracing"))]
impl Drop for OpGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        #[cfg(feature = "otel")]
        {
            if let (Some(start), Some(obs)) = (self.start.take(), &self.otel)
                && let Some(m) = &obs.metrics
            {
                m.record_operation_duration(self.op, "cancelled", start.elapsed().as_secs_f64());
            }
            if let Some(cx) = self.otel_cx.take() {
                let span = cx.span();
                span.set_status(Status::error("cancelled"));
                span.end();
            }
        }
        #[cfg(feature = "tracing")]
        self.tracing_span.record("cache.status", "cancelled");
    }
}
