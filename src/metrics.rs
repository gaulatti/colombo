use std::sync::Arc;

use anyhow::Result;
use prometheus::{
    Encoder, GaugeVec, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};

#[derive(Clone)]
pub struct Metrics {
    registry: Registry,
    pub authentication_attempts: IntCounterVec,
    pub ftp_connection_events: IntCounterVec,
    pub upload_events: IntCounterVec,
    pub dependency_duration: HistogramVec,
    pub retry_attempts: IntCounterVec,
    pub ftp_sessions: IntGauge,
    pub upload_queue_depth: IntGaugeVec,
    pub upload_active: IntGaugeVec,
    pub spool_operations: IntGaugeVec,
    pub spool_oldest_age: GaugeVec,
    pub spool_outcomes: IntCounterVec,
    pub mcp_tool_calls: IntCounterVec,
    pub mcp_auth: IntCounterVec,
    pub mcp_oauth: IntCounterVec,
    pub authentication_unavailable: IntCounterVec,
}

const MCP_TOOLS: &[&str] = &["get_health", "list_uploads", "retry_notification", "other"];
const MCP_TOOL_RESULTS: &[&str] = &[
    "success",
    "denied",
    "refused_token",
    "unavailable",
    "error",
    "other",
];
const MCP_AUTH_RESULTS: &[&str] = &[
    "allowed",
    "denied",
    "invalid",
    "unavailable",
    "rate_limited",
    "other",
];
const MCP_OAUTH_STEPS: &[&str] = &[
    "discovery",
    "register",
    "authorize",
    "callback",
    "token",
    "other",
];
const MCP_OAUTH_RESULTS: &[&str] = &[
    "success", "refused", "expired", "replayed", "error", "other",
];

/// Maps a value onto a closed label set; anything outside it counts as `other`.
fn bounded(value: &str, allowed: &'static [&'static str]) -> &'static str {
    allowed
        .iter()
        .copied()
        .find(|candidate| *candidate == value)
        .unwrap_or("other")
}

impl Metrics {
    pub fn record_authentication_unavailable(
        &self,
        source: &'static str,
        tenant_id: &str,
        stage: &'static str,
        reason: &str,
    ) {
        let source = bounded(source, &["ftp", "http_upload"]);
        let stage = bounded(stage, &["tenant_lookup", "cms_validation", "ingress"]);
        let reason = if let Some(status) = reason
            .strip_prefix("http_5xx_")
            .and_then(|value| value.parse::<u16>().ok())
            .filter(|status| (500..=599).contains(status))
        {
            format!("http_5xx_{status}")
        } else {
            bounded(
                reason,
                &[
                    "database",
                    "connect",
                    "timeout",
                    "redirect",
                    "invalid_body",
                    "io",
                ],
            )
            .to_owned()
        };
        tracing::warn!(tenant_id, stage, reason, "authentication unavailable");
        self.authentication_unavailable
            .with_label_values(&[source, stage, &reason])
            .inc();
    }

    /// Records one MCP tool call. Unknown tool names and results count as `other`.
    pub fn record_mcp_tool(&self, tool: &str, result: &str) {
        self.mcp_tool_calls
            .with_label_values(&[bounded(tool, MCP_TOOLS), bounded(result, MCP_TOOL_RESULTS)])
            .inc();
    }

    /// Records one MCP bearer gate decision.
    pub fn record_mcp_auth(&self, result: &str) {
        self.mcp_auth
            .with_label_values(&[bounded(result, MCP_AUTH_RESULTS)])
            .inc();
    }

    /// Records one OAuth sign-in proxy step outcome.
    pub fn record_mcp_oauth(&self, step: &str, result: &str) {
        self.mcp_oauth
            .with_label_values(&[
                bounded(step, MCP_OAUTH_STEPS),
                bounded(result, MCP_OAUTH_RESULTS),
            ])
            .inc();
    }

    pub fn new(build_version: &str) -> Result<Arc<Self>> {
        let registry = Registry::new();
        let authentication_attempts = IntCounterVec::new(
            Opts::new(
                "colombo_authentication_attempts_total",
                "Authentication attempts",
            ),
            &["source", "result"],
        )?;
        let authentication_unavailable = IntCounterVec::new(
            Opts::new(
                "colombo_authentication_unavailable_total",
                "Unavailable authentication checks",
            ),
            &["source", "stage", "reason"],
        )?;
        let ftp_connection_events = IntCounterVec::new(
            Opts::new(
                "colombo_ftp_connection_events_total",
                "FTP connection lifecycle events",
            ),
            &["event"],
        )?;
        let upload_events = IntCounterVec::new(
            Opts::new("colombo_upload_events_total", "Upload pipeline events"),
            &["source", "stage", "result"],
        )?;
        let dependency_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "colombo_dependency_request_duration_seconds",
                "Outbound dependency request latency",
            ),
            &["dependency", "operation", "result"],
        )?;
        let retry_attempts = IntCounterVec::new(
            Opts::new("colombo_retry_attempts_total", "Upload retry attempts"),
            &["operation", "result"],
        )?;
        let ftp_sessions = IntGauge::new(
            "colombo_ftp_sessions_active",
            "Active authenticated FTP sessions",
        )?;
        let upload_queue_depth = IntGaugeVec::new(
            Opts::new("colombo_upload_queue_depth", "Queued upload work"),
            &["queue"],
        )?;
        let upload_active = IntGaugeVec::new(
            Opts::new(
                "colombo_upload_queue_active_threads",
                "Active upload workers",
            ),
            &["queue"],
        )?;
        let spool_operations = IntGaugeVec::new(
            Opts::new(
                "colombo_upload_spool_operations",
                "Durable upload operations by lifecycle state",
            ),
            &["state"],
        )?;
        let spool_oldest_age = GaugeVec::new(
            Opts::new(
                "colombo_upload_spool_oldest_age_seconds",
                "Age of the oldest durable upload operation by lifecycle state",
            ),
            &["state"],
        )?;
        let spool_outcomes = IntCounterVec::new(
            Opts::new(
                "colombo_upload_spool_outcomes_total",
                "Durable upload acceptance and terminal outcomes",
            ),
            &["source", "outcome"],
        )?;
        authentication_attempts
            .with_label_values(&["ftp", "success"])
            .inc_by(0);
        ftp_connection_events
            .with_label_values(&["connect"])
            .inc_by(0);
        upload_events
            .with_label_values(&["ftp", "accepted", "queued"])
            .inc_by(0);
        dependency_duration.with_label_values(&["cms", "validation_login", "success"]);
        retry_attempts
            .with_label_values(&["credential_refresh", "success"])
            .inc_by(0);
        upload_queue_depth.with_label_values(&["s3_upload"]).set(0);
        upload_queue_depth
            .with_label_values(&["cms_callback"])
            .set(0);
        upload_active.with_label_values(&["s3_upload"]).set(0);
        upload_active.with_label_values(&["cms_callback"]).set(0);
        for state in [
            "accepted",
            "uploading",
            "delivered",
            "callback_confirmed",
            "failed",
            "expired",
        ] {
            spool_operations.with_label_values(&[state]).set(0);
            spool_oldest_age.with_label_values(&[state]).set(0.0);
        }
        spool_outcomes
            .with_label_values(&["http", "accepted"])
            .inc_by(0);
        let mcp_tool_calls = IntCounterVec::new(
            Opts::new(
                "colombo_mcp_tool_calls_total",
                "MCP tool calls by tool and result",
            ),
            &["tool", "result"],
        )?;
        let mcp_auth = IntCounterVec::new(
            Opts::new(
                "colombo_mcp_auth_total",
                "MCP bearer gate decisions by result",
            ),
            &["result"],
        )?;
        let mcp_oauth = IntCounterVec::new(
            Opts::new(
                "colombo_mcp_oauth_total",
                "MCP OAuth sign-in proxy steps by step and result",
            ),
            &["step", "result"],
        )?;
        for tool in MCP_TOOLS {
            for result in MCP_TOOL_RESULTS {
                mcp_tool_calls.with_label_values(&[tool, result]).inc_by(0);
            }
        }
        for result in MCP_AUTH_RESULTS {
            mcp_auth.with_label_values(&[result]).inc_by(0);
        }
        for step in MCP_OAUTH_STEPS {
            for result in MCP_OAUTH_RESULTS {
                mcp_oauth.with_label_values(&[step, result]).inc_by(0);
            }
        }

        registry.register(Box::new(authentication_attempts.clone()))?;
        registry.register(Box::new(authentication_unavailable.clone()))?;
        registry.register(Box::new(ftp_connection_events.clone()))?;
        registry.register(Box::new(upload_events.clone()))?;
        registry.register(Box::new(dependency_duration.clone()))?;
        registry.register(Box::new(retry_attempts.clone()))?;
        registry.register(Box::new(ftp_sessions.clone()))?;
        registry.register(Box::new(upload_queue_depth.clone()))?;
        registry.register(Box::new(upload_active.clone()))?;
        registry.register(Box::new(spool_operations.clone()))?;
        registry.register(Box::new(spool_oldest_age.clone()))?;
        registry.register(Box::new(spool_outcomes.clone()))?;
        registry.register(Box::new(mcp_tool_calls.clone()))?;
        registry.register(Box::new(mcp_auth.clone()))?;
        registry.register(Box::new(mcp_oauth.clone()))?;
        let build = IntGaugeVec::new(
            Opts::new("colombo_build_identity", "Running Colombo build identity"),
            &["service", "version"],
        )?;
        build.with_label_values(&["colombo", build_version]).set(1);
        registry.register(Box::new(build))?;
        Ok(Arc::new(Self {
            registry,
            authentication_attempts,
            authentication_unavailable,
            ftp_connection_events,
            upload_events,
            dependency_duration,
            retry_attempts,
            ftp_sessions,
            upload_queue_depth,
            upload_active,
            spool_operations,
            spool_oldest_age,
            spool_outcomes,
            mcp_tool_calls,
            mcp_auth,
            mcp_oauth,
        }))
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut output = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut output)?;
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_authentication_records_only_classified_diagnostics() {
        let metrics = Metrics::new("auth-reasons-test").unwrap();
        let output = Arc::new(std::sync::Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(CapturedWriter(output.clone()))
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            for (stage, reason) in [
                ("tenant_lookup", "database"),
                ("cms_validation", "connect"),
                ("cms_validation", "timeout"),
                ("cms_validation", "redirect"),
                ("cms_validation", "http_5xx_503"),
                ("cms_validation", "invalid_body"),
                ("ingress", "io"),
            ] {
                metrics.record_authentication_unavailable("ftp", "tenant-42", stage, reason);
            }
        });
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        let exposition = String::from_utf8(metrics.encode().unwrap()).unwrap();
        assert_eq!(logs.lines().count(), 7);
        for (stage, reason) in [
            ("tenant_lookup", "database"),
            ("cms_validation", "connect"),
            ("cms_validation", "timeout"),
            ("cms_validation", "redirect"),
            ("cms_validation", "http_5xx_503"),
            ("cms_validation", "invalid_body"),
            ("ingress", "io"),
        ] {
            assert!(logs.contains(&format!("reason={reason:?}")));
            assert!(logs.contains(&format!("stage={stage:?}")));
            assert!(exposition.contains(&format!("reason=\"{reason}\"")));
            assert!(exposition.contains(&format!("stage=\"{stage}\"")));
        }
        assert!(logs.contains("tenant_id=\"tenant-42\""));
        assert!(exposition.contains("colombo_authentication_unavailable_total"));
    }

    #[test]
    fn unavailable_metric_normalizes_untrusted_diagnostic_labels() {
        let metrics = Metrics::new("auth-label-bound-test").unwrap();
        metrics.record_authentication_unavailable(
            "https://host/private?secret=value",
            "tenant-42",
            "https://host/private?secret=value",
            "https://host/private?secret=value",
        );
        metrics.record_authentication_unavailable(
            "ftp",
            "tenant-42",
            "cms_validation",
            "http_5xx_503",
        );
        let exposition = String::from_utf8(metrics.encode().unwrap()).unwrap();
        assert!(exposition.contains("stage=\"other\""));
        assert!(exposition.contains("reason=\"other\""));
        assert!(exposition.contains("stage=\"cms_validation\""));
        assert!(exposition.contains("reason=\"http_5xx_503\""));
        assert!(exposition.contains("source=\"other\""));
        assert!(!exposition.contains("secret=value"));
    }

    #[derive(Clone)]
    struct CapturedWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedWriter {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl std::io::Write for CapturedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn mcp_families_are_exposed_bounded_and_free_of_identifiers() {
        let metrics = Metrics::new("test-sha").unwrap();
        metrics.record_mcp_tool("list_uploads", "success");
        metrics.record_mcp_tool("tenant-42-secret-name", "free text with spaces");
        metrics.record_mcp_auth("allowed");
        metrics.record_mcp_auth("bearer pmp_pat_secret");
        metrics.record_mcp_oauth("callback", "replayed");
        metrics.record_mcp_oauth("https://attacker.example/x", "error");
        let text = String::from_utf8(metrics.encode().unwrap()).unwrap();
        for family in [
            "colombo_mcp_tool_calls_total",
            "colombo_mcp_auth_total",
            "colombo_mcp_oauth_total",
        ] {
            assert!(
                text.contains(&format!("# TYPE {family} counter")),
                "{family}"
            );
        }
        assert!(text.contains("colombo_mcp_tool_calls_total{result=\"other\",tool=\"other\"} 1"));
        assert!(
            text.contains(
                "colombo_mcp_tool_calls_total{result=\"success\",tool=\"list_uploads\"} 1"
            )
        );
        assert!(text.contains("colombo_mcp_auth_total{result=\"other\"} 1"));
        assert!(text.contains("colombo_mcp_oauth_total{result=\"error\",step=\"other\"} 1"));
        assert!(text.contains("colombo_mcp_oauth_total{result=\"replayed\",step=\"callback\"} 1"));
        for line in text.lines().filter(|line| line.starts_with("colombo_mcp_")) {
            for forbidden in [
                "user=", "tenant=", "token=", "url=", "text=", "secret", "pmp_pat", "attacker",
            ] {
                assert!(!line.contains(forbidden), "forbidden label in {line}");
            }
        }
    }

    #[test]
    fn exposition_has_required_bounded_families_and_build() {
        let metrics = Metrics::new("test-sha").unwrap();
        metrics
            .authentication_attempts
            .with_label_values(&["ftp", "success"])
            .inc();
        metrics.ftp_sessions.set(0);
        metrics
            .upload_queue_depth
            .with_label_values(&["s3_upload"])
            .set(0);
        metrics
            .upload_active
            .with_label_values(&["s3_upload"])
            .set(0);
        metrics
            .ftp_connection_events
            .with_label_values(&["disconnect"])
            .inc();
        metrics
            .upload_events
            .with_label_values(&["ftp", "complete", "success"])
            .inc();
        metrics
            .dependency_duration
            .with_label_values(&["s3", "put_object", "success"])
            .observe(0.1);
        metrics
            .retry_attempts
            .with_label_values(&["s3_put", "success"])
            .inc();
        let text = String::from_utf8(metrics.encode().unwrap()).unwrap();
        for family in [
            "colombo_build_identity",
            "colombo_ftp_sessions_active",
            "colombo_upload_queue_depth",
            "colombo_upload_queue_active_threads",
            "colombo_authentication_attempts_total",
            "colombo_ftp_connection_events_total",
            "colombo_upload_events_total",
            "colombo_dependency_request_duration_seconds",
            "colombo_retry_attempts_total",
            "colombo_upload_spool_operations",
            "colombo_upload_spool_oldest_age_seconds",
            "colombo_upload_spool_outcomes_total",
        ] {
            assert!(text.contains(family), "missing {family}");
        }
        assert!(text.contains("service=\"colombo\""));
        assert!(text.contains("version=\"test-sha\""));
        assert!(text.contains("source=\"ftp\""));
        assert!(text.contains("operation=\"put_object\""));
        for forbidden in [
            "username",
            "assignment_id",
            "filename",
            "bucket",
            "url",
            "exception",
        ] {
            assert!(
                !text.contains(&format!("{forbidden}=\"")),
                "exposed forbidden label {forbidden}"
            );
        }
    }
}
