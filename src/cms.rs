use std::{sync::Arc, time::Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};

use crate::{
    domain::{SessionData, Tenant, ValidationResponse},
    metrics::Metrics,
};

#[derive(Debug, thiserror::Error)]
pub enum ValidationError {
    #[error("credentials denied")]
    Denied,
    #[error("CMS unavailable")]
    Unavailable(#[source] anyhow::Error),
}

#[derive(Debug, thiserror::Error)]
#[error("CMS unavailable")]
pub struct CmsUnavailable {
    pub reason: ValidationFailure,
    #[source]
    pub source: anyhow::Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValidationFailure {
    Connect,
    Timeout,
    Redirect,
    Http5xx(u16),
    InvalidBody,
}
impl ValidationFailure {
    pub fn label(self) -> String {
        match self {
            Self::Connect => "connect".into(),
            Self::Timeout => "timeout".into(),
            Self::Redirect => "redirect".into(),
            Self::Http5xx(code) => format!("http_5xx_{code}"),
            Self::InvalidBody => "invalid_body".into(),
        }
    }
}

/// Converts a validation failure into the closed authentication metric reason set.
/// The wrapped error is deliberately never formatted: reqwest errors can retain URLs.
pub fn unavailable_reason(error: &ValidationError) -> Option<String> {
    match error {
        ValidationError::Unavailable(error) => Some(
            error
                .downcast_ref::<CmsUnavailable>()
                .map(|error| error.reason.label())
                .unwrap_or_else(|| "connect".into()),
        ),
        ValidationError::Denied => None,
    }
}

/// Records an unavailable CMS result without formatting its wrapped transport
/// error, which can retain endpoint secrets.
pub fn record_authentication_unavailable(
    metrics: &Metrics,
    source: &'static str,
    tenant_id: &str,
    error: &ValidationError,
) {
    if let Some(reason) = unavailable_reason(error) {
        metrics.record_authentication_unavailable(source, tenant_id, "cms_validation", &reason);
    }
}

fn classify_transport(timeout: bool) -> ValidationFailure {
    if timeout {
        ValidationFailure::Timeout
    } else {
        ValidationFailure::Connect
    }
}

fn classify_status(status: reqwest::StatusCode) -> Option<ValidationFailure> {
    if status.is_redirection() {
        Some(ValidationFailure::Redirect)
    } else if status.is_server_error() {
        Some(ValidationFailure::Http5xx(status.as_u16()))
    } else {
        None
    }
}

#[derive(Clone)]
pub struct CmsClient {
    client: reqwest::Client,
    metrics: Arc<Metrics>,
}

impl CmsClient {
    pub fn new(metrics: Arc<Metrics>) -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
            metrics,
        })
    }

    pub async fn validate(
        &self,
        tenant: &Tenant,
        password: &str,
        operation: &'static str,
    ) -> Result<SessionData, ValidationError> {
        Self::validate_with(&self.metrics, tenant, password, operation, async {
            self.client
                .post(&tenant.validation_endpoint)
                .header("X-Colombo-API-Key", &tenant.api_key)
                .json(&serde_json::json!({"key": password}))
                .send()
                .await
                .map_err(|error| {
                    let timeout = error.is_timeout();
                    (timeout, error)
                })
        })
        .await
    }

    pub(crate) async fn validate_with(
        metrics: &Metrics,
        tenant: &Tenant,
        password: &str,
        operation: &'static str,
        transport: impl std::future::Future<Output = Result<reqwest::Response, (bool, reqwest::Error)>>,
    ) -> Result<SessionData, ValidationError> {
        let start = Instant::now();
        let observe = |result: &'static str, start: Instant| {
            metrics
                .dependency_duration
                .with_label_values(&["cms", operation, result])
                .observe(start.elapsed().as_secs_f64());
        };
        let response = match transport.await {
            Ok(response) => response,
            Err((timeout, error)) => {
                observe("unavailable", start);
                return Err(ValidationError::Unavailable(anyhow::Error::new(
                    CmsUnavailable {
                        reason: classify_transport(timeout),
                        source: error.into(),
                    },
                )));
            }
        };
        let status = response.status();
        if status.is_client_error() {
            observe("denied", start);
            return Err(ValidationError::Denied);
        }
        if !status.is_success() {
            observe("unavailable", start);
            let reason = classify_status(status).unwrap_or(ValidationFailure::Connect);
            return Err(ValidationError::Unavailable(anyhow::Error::new(
                CmsUnavailable {
                    reason,
                    source: anyhow!("CMS validation returned {status}"),
                },
            )));
        }
        let parsed: ValidationResponse = match response.json().await {
            Ok(parsed) => parsed,
            Err(error) => {
                observe("unavailable", start);
                return Err(ValidationError::Unavailable(anyhow::Error::new(
                    CmsUnavailable {
                        reason: ValidationFailure::InvalidBody,
                        source: error.into(),
                    },
                )));
            }
        };
        if parsed.assignment_id.trim().is_empty() || !parsed.upload.valid() {
            observe("denied", start);
            return Err(ValidationError::Denied);
        }
        observe("success", start);
        Ok(SessionData {
            tenant: tenant.clone(),
            assignment_id: parsed.assignment_id,
            upload: Some(parsed.upload),
            validation_key: Some(password.to_owned()),
        })
    }

    pub async fn next_sequence(&self, session: &SessionData) -> Result<u64> {
        let upload = session
            .upload
            .as_ref()
            .context("upload credentials missing")?;
        let endpoint = upload
            .sequence_endpoint
            .as_deref()
            .context("sequence endpoint missing")?;
        let endpoint = url::Url::parse(&session.tenant.validation_endpoint)?.join(endpoint)?;
        let start = Instant::now();
        let result = async {
            let response = self
                .client
                .post(endpoint)
                .header("X-Colombo-API-Key", &session.tenant.api_key)
                .json(&serde_json::json!({"assignment_id": session.assignment_id}))
                .send()
                .await?;
            let status = response.status();
            if !status.is_success() {
                bail!("CMS sequence returned {status}");
            }
            #[derive(Deserialize)]
            struct Body {
                sequence: serde_json::Value,
            }
            let raw = response.json::<Body>().await?.sequence;
            let sequence = raw
                .as_u64()
                .or_else(|| raw.as_str().and_then(|v| v.parse().ok()))
                .context("CMS sequence response is invalid")?;
            if sequence < 1 {
                bail!("CMS sequence response is invalid");
            }
            Ok(sequence)
        }
        .await;
        self.observe(
            "cms",
            "sequence",
            if result.is_ok() { "success" } else { "error" },
            start,
        );
        result
    }

    pub async fn photo_callback(
        &self,
        session: &SessionData,
        s3_url: &str,
        original: &str,
        target: &str,
    ) -> Result<CallbackOutcome> {
        #[derive(Serialize)]
        struct Body<'a> {
            assignment_id: &'a str,
            s3_url: &'a str,
            original_filename: &'a str,
            target_filename: &'a str,
        }
        let start = Instant::now();
        let response = match self
            .client
            .post(&session.tenant.photo_endpoint)
            .header("X-Colombo-API-Key", &session.tenant.api_key)
            .json(&Body {
                assignment_id: &session.assignment_id,
                s3_url,
                original_filename: original,
                target_filename: target,
            })
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                self.observe("cms", "photo_callback", "error", start);
                return Err(error.into());
            }
        };
        let status = response.status();
        if status.is_success() {
            self.observe("cms", "photo_callback", "success", start);
            Ok(CallbackOutcome::Accepted)
        } else if status.is_client_error() {
            self.observe("cms", "photo_callback", "denied", start);
            Ok(CallbackOutcome::Denied)
        } else {
            self.observe("cms", "photo_callback", "error", start);
            bail!("CMS callback returned {status}")
        }
    }

    fn observe(
        &self,
        dependency: &'static str,
        operation: &'static str,
        result: &'static str,
        start: Instant,
    ) {
        self.metrics
            .dependency_duration
            .with_label_values(&[dependency, operation, result])
            .observe(start.elapsed().as_secs_f64());
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackOutcome {
    Accepted,
    Denied,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_connect_failure_has_connect_reason() {
        assert_eq!(classify_transport(false), ValidationFailure::Connect);
    }

    #[test]
    fn transport_timeout_has_timeout_reason() {
        assert_eq!(classify_transport(true), ValidationFailure::Timeout);
    }

    #[test]
    fn redirect_status_has_redirect_reason() {
        assert_eq!(
            classify_status(reqwest::StatusCode::FOUND),
            Some(ValidationFailure::Redirect)
        );
    }

    #[test]
    fn server_error_status_keeps_only_its_bounded_status() {
        assert_eq!(
            classify_status(reqwest::StatusCode::SERVICE_UNAVAILABLE),
            Some(ValidationFailure::Http5xx(503))
        );
    }

    #[test]
    fn invalid_body_reason_is_classified_without_body_content() {
        let failure = ValidationFailure::InvalidBody;
        assert_eq!(failure.label(), "invalid_body");
    }

    #[test]
    fn auth_boundary_reason_mapping_covers_every_required_fault() {
        for (failure, expected) in [
            (ValidationFailure::Connect, "connect"),
            (ValidationFailure::Timeout, "timeout"),
            (ValidationFailure::Redirect, "redirect"),
            (ValidationFailure::Http5xx(503), "http_5xx_503"),
            (ValidationFailure::InvalidBody, "invalid_body"),
        ] {
            let error = ValidationError::Unavailable(anyhow::Error::new(CmsUnavailable {
                reason: failure,
                source: anyhow::anyhow!("classified test source"),
            }));
            assert_eq!(unavailable_reason(&error).as_deref(), Some(expected));
        }
    }
}

// Service-backed tests of this module live outside the source file.
#[cfg(test)]
include!("../tests/specs/cms.http.spec.rs");
