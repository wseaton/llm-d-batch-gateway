//! Log output, OTLP span export and W3C trace context extraction.

use std::io::IsTerminal as _;

use axum::http::HeaderMap;
use opentelemetry::{
    propagation::{Extractor, TextMapPropagator as _},
    trace::TracerProvider as _,
};
use opentelemetry_otlp::{SpanExporter, WithExportConfig as _};
use opentelemetry_sdk::{
    Resource,
    propagation::TraceContextPropagator,
    trace::{Sampler, SdkTracerProvider},
};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::{
    EnvFilter, Layer, Registry, layer::Layered, layer::SubscriberExt as _,
    util::SubscriberInitExt as _,
};

use crate::config::{LogFormat, LoggingConfig, SamplerConfig, TracingConfig};

/// The installed subscriber and, when export is configured, the span
/// exporter to flush at exit.
#[derive(Debug)]
pub struct Telemetry {
    /// The OTLP tracer provider, if spans are exported.
    provider: Option<SdkTracerProvider>,
}

/// Logging or tracing could not be set up.
#[derive(Debug, thiserror::Error)]
pub enum TelemetryError {
    /// The log filter does not parse.
    #[error("invalid log filter")]
    Filter(#[source] tracing_subscriber::filter::ParseError),
    /// The OTLP exporter could not be built.
    #[error("build OTLP span exporter")]
    Exporter(#[source] opentelemetry_otlp::ExporterBuildError),
    /// A global subscriber is already installed.
    #[error("install tracing subscriber")]
    Install(#[source] tracing_subscriber::util::TryInitError),
}

/// The subscriber below the output layers.
type Base = Layered<EnvFilter, Registry>;

impl Telemetry {
    /// Install the process-wide subscriber: `rust_log`, when set, replaces
    /// the configured filter. Must run inside a Tokio runtime when an OTLP
    /// endpoint is configured.
    ///
    /// # Errors
    ///
    /// Returns [`TelemetryError`] for an invalid filter, an exporter that
    /// cannot be built, or a subscriber that is already installed.
    pub fn init(
        logging: &LoggingConfig,
        tracing: &TracingConfig,
        rust_log: Option<&str>,
    ) -> Result<Self, TelemetryError> {
        let filter = EnvFilter::try_new(rust_log.unwrap_or(&logging.level))
            .map_err(TelemetryError::Filter)?;
        let mut layers: Vec<Box<dyn Layer<Base> + Send + Sync>> = vec![match logging.format {
            LogFormat::Json => tracing_subscriber::fmt::layer()
                .json()
                .with_current_span(true)
                .boxed(),
            LogFormat::Text => tracing_subscriber::fmt::layer()
                .with_ansi(std::io::stdout().is_terminal())
                .boxed(),
        }];
        let provider = match &tracing.otlp_endpoint {
            Some(endpoint) => {
                let exporter = SpanExporter::builder()
                    .with_tonic()
                    .with_endpoint(endpoint)
                    .build()
                    .map_err(TelemetryError::Exporter)?;
                let provider = SdkTracerProvider::builder()
                    .with_sampler(sampler(tracing.sampler))
                    .with_batch_exporter(exporter)
                    .with_resource(
                        Resource::builder()
                            .with_service_name(tracing.service_name.clone())
                            .build(),
                    )
                    .build();
                layers.push(
                    tracing_opentelemetry::layer()
                        .with_tracer(provider.tracer("batch-gateway"))
                        .boxed(),
                );
                Some(provider)
            }
            None => None,
        };
        tracing_subscriber::registry()
            .with(filter)
            .with(layers)
            .try_init()
            .map_err(TelemetryError::Install)?;
        Ok(Self { provider })
    }

    /// Flush and stop span export.
    pub fn shutdown(self) {
        if let Some(provider) = self.provider
            && let Err(error) = provider.shutdown()
        {
            tracing::warn!(error = %error, "failed to flush exported spans");
        }
    }
}

/// The span sampler `config` names. Under `always_on` every span is
/// sampled, whatever the sampled flag of a client's `traceparent`, which
/// still links the span to the client's trace.
fn sampler(config: SamplerConfig) -> Sampler {
    match config {
        SamplerConfig::AlwaysOn {} => Sampler::AlwaysOn,
        SamplerConfig::ParentBasedRatio { ratio } => {
            Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(ratio.get())))
        }
        SamplerConfig::Ratio { ratio } => Sampler::TraceIdRatioBased(ratio.get()),
    }
}

/// Install a log-only subscriber writing to standard error, for commands
/// that do not start the roles: `rust_log`, when set, replaces the
/// configured filter.
///
/// # Errors
///
/// Returns [`TelemetryError`] for an invalid filter or a subscriber that is
/// already installed.
pub fn init_stderr(logging: &LoggingConfig, rust_log: Option<&str>) -> Result<(), TelemetryError> {
    let filter =
        EnvFilter::try_new(rust_log.unwrap_or(&logging.level)).map_err(TelemetryError::Filter)?;
    let layer = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let layer = match logging.format {
        LogFormat::Json => layer.json().boxed(),
        LogFormat::Text => layer.with_ansi(std::io::stderr().is_terminal()).boxed(),
    };
    tracing_subscriber::registry()
        .with(filter)
        .with(layer)
        .try_init()
        .map_err(TelemetryError::Install)
}

/// Make the W3C `traceparent` of `headers`, if any, the parent of `span`.
pub fn set_remote_parent(span: &tracing::Span, headers: &HeaderMap) {
    if span.is_disabled() || !headers.contains_key("traceparent") {
        return;
    }
    let context = TraceContextPropagator::new().extract(&HeaderExtractor(headers));
    if let Err(error) = span.set_parent(context) {
        tracing::trace!(error = %error, "span has no OpenTelemetry context");
    }
}

/// Reads propagation fields from request headers.
struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(axum::http::HeaderName::as_str).collect()
    }
}

#[cfg(test)]
mod tests {
    use axum::http::{HeaderMap, HeaderValue};
    use opentelemetry::{
        propagation::{Extractor as _, TextMapPropagator as _},
        trace::{SpanKind, TraceContextExt as _},
    };
    use opentelemetry_sdk::{
        propagation::TraceContextPropagator,
        trace::{SamplingDecision, ShouldSample as _},
    };

    use crate::{
        config::SamplerConfig,
        telemetry::{HeaderExtractor, sampler},
    };

    #[test]
    fn a_remote_parent_does_not_decide_sampling() {
        for flags in ["00", "01"] {
            let mut headers = HeaderMap::new();
            headers.insert(
                "traceparent",
                HeaderValue::from_str(&format!(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-{flags}"
                ))
                .unwrap(),
            );
            let parent = TraceContextPropagator::new().extract(&HeaderExtractor(&headers));
            let trace_id = parent.span().span_context().trace_id();
            assert!(parent.span().span_context().is_remote());
            let result = sampler(SamplerConfig::AlwaysOn {}).should_sample(
                Some(&parent),
                trace_id,
                "GET /v1/files",
                &SpanKind::Server,
                &[],
                &[],
            );
            assert_eq!(
                result.decision,
                SamplingDecision::RecordAndSample,
                "{flags}"
            );
        }
    }

    #[test]
    fn configured_samplers_follow_or_ignore_the_parent() {
        let decide = |config: SamplerConfig, flags: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(
                "traceparent",
                HeaderValue::from_str(&format!(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-{flags}"
                ))
                .unwrap(),
            );
            let parent = TraceContextPropagator::new().extract(&HeaderExtractor(&headers));
            let trace_id = parent.span().span_context().trace_id();
            sampler(config)
                .should_sample(
                    Some(&parent),
                    trace_id,
                    "POST /v1/batches",
                    &SpanKind::Server,
                    &[],
                    &[],
                )
                .decision
        };
        let ratio = |value: f64| value.try_into().unwrap();
        let parent_based = |value| SamplerConfig::ParentBasedRatio {
            ratio: ratio(value),
        };
        assert_eq!(
            decide(parent_based(0.0), "01"),
            SamplingDecision::RecordAndSample
        );
        assert_eq!(decide(parent_based(1.0), "00"), SamplingDecision::Drop);
        assert_eq!(
            decide(SamplerConfig::Ratio { ratio: ratio(0.0) }, "01"),
            SamplingDecision::Drop
        );
        assert_eq!(
            decide(SamplerConfig::Ratio { ratio: ratio(1.0) }, "00"),
            SamplingDecision::RecordAndSample
        );
        let root = |config: SamplerConfig| {
            sampler(config)
                .should_sample(
                    None,
                    opentelemetry::trace::TraceId::from_bytes([7; 16]),
                    "POST /v1/batches",
                    &SpanKind::Server,
                    &[],
                    &[],
                )
                .decision
        };
        assert_eq!(root(parent_based(0.0)), SamplingDecision::Drop);
        assert_eq!(root(parent_based(1.0)), SamplingDecision::RecordAndSample);
    }

    #[test]
    fn traceparent_is_extracted_from_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "traceparent",
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        let extractor = HeaderExtractor(&headers);
        assert_eq!(extractor.keys(), ["traceparent"]);
        let context = TraceContextPropagator::new().extract(&extractor);
        assert_eq!(
            context.span().span_context().trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        let empty = TraceContextPropagator::new().extract(&HeaderExtractor(&HeaderMap::new()));
        assert!(!empty.span().span_context().is_valid());
    }
}
