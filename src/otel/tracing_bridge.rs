//! OpenTelemetry tracing spans (`feature = "otel"`) and optional `tracing` crate spans
//! (`feature = "tracing"`).

#[cfg(feature = "otel")]
use opentelemetry::global::BoxedSpan;
#[cfg(feature = "otel")]
use opentelemetry::global::BoxedTracer;
#[cfg(feature = "otel")]
use opentelemetry::trace::{Span, SpanKind, Status, Tracer};
#[cfg(feature = "otel")]
use opentelemetry::KeyValue;

#[cfg(feature = "otel")]
pub(crate) fn start_otel_span(
    tracer: &BoxedTracer,
    op: &'static str,
    key: Option<&str>,
    key_count: Option<usize>,
    record_keys_in_spans: bool,
    base_attrs: &[KeyValue],
) -> BoxedSpan {
    let span_name = span_name_for_op(op);
    let mut attrs = Vec::with_capacity(base_attrs.len() + 3);
    attrs.extend_from_slice(base_attrs);
    attrs.push(KeyValue::new("cache.operation", op));
    if let Some(count) = key_count {
        attrs.push(KeyValue::new("cache.key_count", count as i64));
    }
    if record_keys_in_spans
        && let Some(k) = key
    {
        attrs.push(KeyValue::new("cache.key", k.to_string()));
    }

    tracer
        .span_builder(span_name)
        .with_kind(SpanKind::Client)
        .with_attributes(attrs)
        .start(tracer)
}

#[cfg(feature = "otel")]
fn span_name_for_op(op: &'static str) -> &'static str {
    match op {
        "get" => "cache.get",
        "get_and_expire" => "cache.get_and_expire",
        "get_del" => "cache.get_del",
        "mget" => "cache.mget",
        "mget_ordered" => "cache.mget_ordered",
        "set" => "cache.set",
        "set_if_absent" => "cache.set_if_absent",
        "set_if_present" => "cache.set_if_present",
        "mset" => "cache.mset",
        "mset_with_ttl" => "cache.mset_with_ttl",
        "delete" => "cache.delete",
        "delete_many" => "cache.delete_many",
        "exists" => "cache.exists",
        "expire" => "cache.expire",
        "persist" => "cache.persist",
        "ttl" => "cache.ttl",
        "inspect_raw" => "cache.inspect_raw",
        _ => "cache.operation",
    }
}

#[cfg(feature = "otel")]
pub(crate) fn record_span_error(span: &mut BoxedSpan, err: &crate::error::Error) {
    let msg = err.to_string();
    span.add_event(
        "exception",
        vec![KeyValue::new("exception.message", msg.clone())],
    );
    span.set_status(Status::error(msg));
}

#[cfg(feature = "tracing")]
pub(crate) fn start_tracing_span(op: &'static str, key_count: Option<usize>) -> tracing::Span {
    tracing::debug_span!(
        "rediscache.operation",
        cache.operation = op,
        cache.serializer = tracing::field::Empty,
        cache.codec = tracing::field::Empty,
        cache.hit = tracing::field::Empty,
        cache.key_count = key_count.map(|c| c as u64),
        cache.value.size = tracing::field::Empty,
        cache.value.serialized_size = tracing::field::Empty,
        cache.status = tracing::field::Empty,
    )
}
