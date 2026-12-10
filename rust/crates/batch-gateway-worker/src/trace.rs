//! Trace context of batch processing: the `process-batch` span of a claimed
//! batch, parented on the context stored at creation, the context each
//! dispatched request carries, and the conversion of a span's OpenTelemetry
//! context to a stored [`TraceContext`].

use batch_gateway_core::{
    batches::ownership::{OwnedBatch, WorkerId},
    trace_context::{TraceContext, TraceParent, TraceState},
};
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState as OtelTraceState,
};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// The span a worker processes claimed batch `owned` under: a child of the
/// batch's stored trace context, or the root of a new trace when it has
/// none, never a child of the worker's own span.
pub(crate) fn batch_span(owned: &OwnedBatch, worker: &WorkerId) -> tracing::Span {
    let span = tracing::info_span!(
        "batch",
        otel.name = "process-batch",
        batch_id = %owned.info.id,
        worker_id = %worker,
        epoch = owned.lease.epoch,
        tenant.id = owned.owner.tenant_id(),
        batch.input_file.id = %owned.info.input_file_id,
    );
    let parent = owned
        .trace_context
        .as_ref()
        .map(remote_parent)
        .unwrap_or_default();
    if let Err(error) = span.set_parent(parent) {
        tracing::trace!(error = %error, "batch span has no OpenTelemetry context");
    }
    span
}

/// The OpenTelemetry context whose span is the remote span `trace` names.
fn remote_parent(trace: &TraceContext) -> opentelemetry::Context {
    let parent = trace.traceparent();
    let state = trace
        .tracestate()
        .and_then(|state| state.as_str().parse::<OtelTraceState>().ok())
        .unwrap_or_default();
    opentelemetry::Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes(parent.trace_id()),
        SpanId::from_bytes(parent.parent_id()),
        TraceFlags::new(parent.flags()),
        true,
        state,
    ))
}

/// The trace context a request dispatched under `span` carries: the span's
/// own when spans are exported, otherwise `stored`, so the trace continues
/// through llm-d-async either way.
pub(crate) fn outgoing(
    span: &tracing::Span,
    stored: Option<&TraceContext>,
) -> Option<TraceContext> {
    span_trace_context(span).or_else(|| stored.cloned())
}

/// The W3C trace context of `span` as OpenTelemetry sees it: `None` when
/// the span is disabled or no OpenTelemetry layer is installed, that is
/// when spans are not exported.
#[must_use]
pub fn span_trace_context(span: &tracing::Span) -> Option<TraceContext> {
    let context = span.context();
    let span_context = context.span().span_context().clone();
    if !span_context.is_valid() {
        return None;
    }
    let parent = TraceParent::new(
        span_context.trace_id().to_bytes(),
        span_context.span_id().to_bytes(),
        span_context.trace_flags().to_u8(),
    )
    .ok()?;
    let state = span_context
        .trace_state()
        .header()
        .parse::<TraceState>()
        .ok();
    Some(TraceContext::new(parent, state))
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::trace_context::TraceContext;
    use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    use crate::trace::{outgoing, remote_parent};

    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    fn stored(state: Option<&str>) -> TraceContext {
        TraceContext::from_stored(PARENT, state).unwrap()
    }

    #[test]
    fn without_an_otel_layer_the_stored_context_is_sent() {
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry());
        let span = tracing::info_span!("dispatch");
        assert_eq!(
            outgoing(&span, Some(&stored(Some("v=1")))),
            Some(stored(Some("v=1")))
        );
        assert_eq!(outgoing(&span, None), None);
        assert_eq!(outgoing(&tracing::Span::none(), None), None);
    }

    #[test]
    fn with_an_otel_layer_the_span_context_is_sent_under_the_stored_trace() {
        for (sampler, sampled) in [(Sampler::AlwaysOn, true), (Sampler::AlwaysOff, false)] {
            let provider = SdkTracerProvider::builder().with_sampler(sampler).build();
            let subscriber = tracing_subscriber::registry()
                .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
            let _guard = tracing::subscriber::set_default(subscriber);
            let span = tracing::info_span!("batch");
            span.set_parent(remote_parent(&stored(Some("v=1,w=2"))))
                .unwrap();
            let sent = outgoing(&span, Some(&stored(None))).unwrap();
            let parent = sent.traceparent();
            assert_eq!(parent.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
            assert_ne!(parent.parent_id_hex(), "00f067aa0ba902b7");
            assert_eq!(
                parent.parent_id(),
                span.context().span().span_context().span_id().to_bytes()
            );
            assert_eq!(parent.sampled(), sampled);
            assert_eq!(sent.tracestate().unwrap().as_str(), "v=1,w=2");
        }
    }

    #[test]
    fn a_new_root_span_without_trace_state_sends_none() {
        let provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        let _guard = tracing::subscriber::set_default(subscriber);
        let span = tracing::info_span!("batch");
        let sent = outgoing(&span, None).unwrap();
        assert!(sent.traceparent().sampled());
        assert_eq!(sent.tracestate(), None);
    }

    #[test]
    fn the_remote_parent_keeps_every_field() {
        let context = remote_parent(&stored(Some("v=1")));
        let span = context.span();
        let parent = span.span_context();
        assert!(parent.is_remote());
        assert!(parent.is_sampled());
        assert_eq!(
            parent.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(parent.span_id().to_string(), "00f067aa0ba902b7");
        assert_eq!(parent.trace_state().header(), "v=1");
    }
}
