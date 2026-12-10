//! Envoy native metrics defined at filter-config creation time and exposed on
//! Envoy's `/stats/prometheus` admin endpoint.

use batch_gateway_core::api::metrics as names;
use envoy_proxy_dynamic_modules_rust_sdk::{
    EnvoyCounterId, EnvoyCounterVecId, EnvoyGaugeVecId, EnvoyHistogramVecId, EnvoyHttpFilter,
    EnvoyHttpFilterConfig,
};

/// Metric handles registered on Envoy's stats store.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EnvoyMetrics {
    http_requests: Option<EnvoyCounterVecId>,
    http_duration: Option<EnvoyHistogramVecId>,
    http_in_flight: Option<EnvoyGaugeVecId>,
    upload_bytes: Option<EnvoyCounterId>,
    download_bytes: Option<EnvoyCounterId>,
    default_tenant_requests: Option<EnvoyCounterId>,
}

impl EnvoyMetrics {
    /// Register all batch-gateway API metric families with Envoy.
    pub(crate) fn register<EC: EnvoyHttpFilterConfig>(config: &mut EC) -> Self {
        Self {
            http_requests: config
                .define_counter_vec(names::HTTP_REQUESTS_TOTAL, &["method", "path", "status"])
                .ok(),
            http_duration: config
                .define_histogram_vec(
                    names::HTTP_REQUEST_DURATION_SECONDS,
                    &["method", "path", "status"],
                )
                .ok(),
            http_in_flight: config
                .define_gauge_vec(names::HTTP_REQUESTS_IN_FLIGHT, &["method", "path"])
                .ok(),
            upload_bytes: config.define_counter(names::FILE_UPLOAD_BYTES_TOTAL).ok(),
            download_bytes: config.define_counter(names::FILE_DOWNLOAD_BYTES_TOTAL).ok(),
            default_tenant_requests: config
                .define_counter(names::DEFAULT_TENANT_REQUESTS_TOTAL)
                .ok(),
        }
    }

    /// Empty no-op metrics handle for unit tests that don't configure an Envoy
    /// stats store.
    #[cfg(test)]
    pub(crate) const fn noop() -> Self {
        Self {
            http_requests: None,
            http_duration: None,
            http_in_flight: None,
            upload_bytes: None,
            download_bytes: None,
            default_tenant_requests: None,
        }
    }

    pub(crate) fn request_started<EHF: EnvoyHttpFilter>(
        &self,
        envoy: &EHF,
        method: &str,
        route: &str,
    ) {
        if let Some(id) = self.http_in_flight {
            let _ = envoy.increase_gauge_vec(id, &[method, route], 1);
        }
    }

    pub(crate) fn request_finished<EHF: EnvoyHttpFilter>(
        &self,
        envoy: &EHF,
        method: &str,
        route: &str,
        status: Option<u32>,
        elapsed_ms: u64,
    ) {
        if let Some(id) = self.http_in_flight {
            let _ = envoy.decrease_gauge_vec(id, &[method, route], 1);
        }
        let Some(status) = status else {
            return;
        };
        let owned;
        let status_label = match status {
            200 => "200",
            201 => "201",
            204 => "204",
            400 => "400",
            401 => "401",
            403 => "403",
            404 => "404",
            405 => "405",
            408 => "408",
            409 => "409",
            413 => "413",
            415 => "415",
            422 => "422",
            429 => "429",
            500 => "500",
            503 => "503",
            _ => {
                owned = status.to_string();
                owned.as_str()
            }
        };
        if let Some(id) = self.http_requests {
            let _ = envoy.increment_counter_vec(id, &[method, route, status_label], 1);
        }
        if let Some(id) = self.http_duration {
            let _ = envoy.record_histogram_value_vec(id, &[method, route, status_label], elapsed_ms);
        }
    }

    pub(crate) fn uploaded<EHF: EnvoyHttpFilter>(&self, envoy: &EHF, bytes: usize) {
        if let (Some(id), Ok(n)) = (self.upload_bytes, u64::try_from(bytes)) {
            if n > 0 {
                let _ = envoy.increment_counter(id, n);
            }
        }
    }

    pub(crate) fn downloaded<EHF: EnvoyHttpFilter>(&self, envoy: &EHF, bytes: usize) {
        if let (Some(id), Ok(n)) = (self.download_bytes, u64::try_from(bytes)) {
            if n > 0 {
                let _ = envoy.increment_counter(id, n);
            }
        }
    }

    pub(crate) fn default_tenant_request<EHF: EnvoyHttpFilter>(&self, envoy: &EHF) {
        if let Some(id) = self.default_tenant_requests {
            let _ = envoy.increment_counter(id, 1);
        }
    }
}
