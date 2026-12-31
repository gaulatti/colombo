use std::{net::SocketAddr, path::Path, sync::Arc};

use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Multipart, Path as AxumPath, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Serialize;
use sqlx::PgPool;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tower_http::{catch_panic::CatchPanicLayer, trace::TraceLayer};
use uuid::Uuid;

use crate::{
    cms::{CmsClient, ValidationError},
    config::PompeiiTarget,
    db,
    mcp::{
        McpDeps, McpState, SystemClock, authorizer,
        oauth::CognitoHttp,
        tools::{PoolProbe, ProbeFuture},
    },
    metrics::Metrics,
    spool::UploadState,
    upload::UploadService,
};

const MAX_UPLOAD_BYTES: usize = 100 * 1024 * 1024;

fn record_tenant_lookup_failure(metrics: &Metrics, source: &'static str) {
    metrics.record_authentication_unavailable(source, "unknown", "tenant_lookup", "database");
}

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub cms: CmsClient,
    pub uploads: Arc<UploadService>,
    pub metrics: Arc<Metrics>,
    pub metrics_token: Arc<str>,
}

/// The application router with MCP wired from defaults: production Pompeii
/// target (fails closed until the wire client exists) and no Cognito client.
pub fn router(state: AppState) -> Router {
    let mcp = default_mcp(&state);
    router_with_mcp(state, mcp)
}

fn default_mcp(state: &AppState) -> Arc<McpState> {
    let deps = McpDeps {
        authorizer: Arc::new(authorizer::production(PompeiiTarget::Production)),
        spool: state.uploads.spool(),
        probe: Arc::new(PoolProbe::new(state.pool.clone())),
        cognito: None,
        exchange: Arc::new(CognitoHttp::new().expect("HTTP client builds")),
        clock: Arc::new(SystemClock),
        metrics: state.metrics.clone(),
    };
    Arc::new(McpState::new(deps).expect("OS random source is available"))
}

/// Application router with the given MCP state. MCP and OAuth routes merge after
/// the trace layer so query strings carrying authorization codes are never logged.
pub fn router_with_mcp(state: AppState, mcp: Arc<McpState>) -> Router {
    let mcp = crate::mcp::router(mcp);
    Router::new()
        .route("/", get(root))
        .route("/upload", post(upload))
        .route("/uploads/{operation_id}", get(upload_status))
        .route("/actuator/health", get(health))
        .route("/actuator/prometheus", get(prometheus))
        .fallback(|| async { StatusCode::UNAUTHORIZED })
        .layer(DefaultBodyLimit::max(MAX_UPLOAD_BYTES))
        .layer(CatchPanicLayer::new())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
        .merge(mcp)
}

async fn root() -> Response {
    Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, "https://gaulatti.com/portfolio/colombo")
        .body(Body::empty())
        .expect("static redirect response")
}

pub async fn serve(port: u16, state: AppState, mcp: Arc<McpState>) -> anyhow::Result<()> {
    async {
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
        tracing::info!(port, "HTTP listener ready");
        // Connect info carries the peer socket address to the MCP sign-in limiter.
        axum::serve(
            listener,
            router_with_mcp(state, mcp).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown_signal())
        .await
    }
    .await
    .map_err(anyhow::Error::from)
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[derive(Serialize)]
struct Accepted {
    status: &'static str,
    assignment_id: String,
    operation_id: Uuid,
}

async fn authenticate_with<L, V, F>(
    metrics: &Metrics,
    status_request: bool,
    lookup: L,
    validate: V,
) -> Result<crate::domain::SessionData, Box<Response>>
where
    L: std::future::Future<Output = Result<Option<crate::domain::Tenant>, sqlx::Error>>,
    V: FnOnce(crate::domain::Tenant) -> F,
    F: std::future::Future<Output = Result<crate::domain::SessionData, ValidationError>>,
{
    let error = |status, message| Box::new(error(status, message));
    let tenant = match lookup.await {
        Ok(Some(value)) => value,
        Ok(None) => {
            tracing::info!("HTTP upload authentication unknown user");
            return Err(if status_request {
                error(StatusCode::UNAUTHORIZED, "Invalid credentials")
            } else {
                error(StatusCode::NOT_FOUND, "No tenant registered for username")
            });
        }
        Err(_err) => {
            if !status_request {
                metrics
                    .authentication_attempts
                    .with_label_values(&["http_upload", "unavailable"])
                    .inc();
            }
            record_tenant_lookup_failure(metrics, "http_upload");
            return Err(error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Tenant lookup failed",
            ));
        }
    };
    let session = match validate(tenant.clone()).await {
        Ok(value) => {
            if !status_request {
                metrics
                    .authentication_attempts
                    .with_label_values(&["http_upload", "success"])
                    .inc();
            }
            value
        }
        Err(ValidationError::Denied) => {
            tracing::info!(tenant_id = tenant.id, "HTTP upload authentication denied");
            if !status_request {
                metrics
                    .authentication_attempts
                    .with_label_values(&["http_upload", "denied"])
                    .inc();
            }
            return Err(error(StatusCode::UNAUTHORIZED, "Invalid credentials"));
        }
        Err(unavailable @ ValidationError::Unavailable(_)) => {
            if !status_request {
                metrics
                    .authentication_attempts
                    .with_label_values(&["http_upload", "unavailable"])
                    .inc();
            }
            crate::cms::record_authentication_unavailable(
                metrics,
                "http_upload",
                &tenant.id.to_string(),
                &unavailable,
            );
            return Err(if status_request {
                error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Authentication unavailable",
                )
            } else {
                error(StatusCode::UNAUTHORIZED, "Invalid credentials")
            });
        }
    };
    Ok(session)
}

async fn upload(
    State(state): State<AppState>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Response {
    let username = match required_header(&headers, "X-Colombo-Username") {
        Some(value) if !value.trim().is_empty() => value,
        _ => {
            return error(
                StatusCode::BAD_REQUEST,
                "X-Colombo-Username header is required",
            );
        }
    };
    let password = match required_header(&headers, "X-Colombo-Password") {
        Some(value) => value,
        None => {
            return error(
                StatusCode::BAD_REQUEST,
                "X-Colombo-Password header is required",
            );
        }
    };
    let session = match authenticate_with(
        &state.metrics,
        false,
        db::tenant_by_username(&state.pool, &username),
        |tenant| {
            let password = &password;
            let cms = &state.cms;
            async move { cms.validate(&tenant, password, "validation_upload").await }
        },
    )
    .await
    {
        Ok(session) => session,
        Err(response) => return *response,
    };
    let mut accepted: Option<(String, tempfile::TempPath)> = None;
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(value)) => value,
            Ok(None) => break,
            Err(err) => return UploadReadError::multipart(err).into_response(),
        };
        if field.name() != Some("file") || accepted.is_some() {
            continue;
        }
        let original = field
            .file_name()
            .filter(|v| !v.trim().is_empty())
            .and_then(|v| Path::new(v).file_name())
            .and_then(|v| v.to_str())
            .unwrap_or("upload")
            .to_owned();
        let temp = match temporary_upload(
            tempfile::Builder::new()
                .prefix("colombo-upload-")
                .tempfile(),
        ) {
            Ok(value) => value,
            Err(err) => return err.into_response(),
        };
        let (file, path) = temp.into_parts();
        let mut output = tokio::fs::File::from_std(file);
        if let Err(response) = copy_upload(field, &mut output, MAX_UPLOAD_BYTES).await {
            return response.into_response();
        }
        drop(output);
        accepted = Some((original, path));
    }
    let Some((original, path)) = accepted else {
        return error(
            StatusCode::BAD_REQUEST,
            "file part is required and must not be empty",
        );
    };
    let assignment_id = session.assignment_id.clone();
    let receipt = match state
        .uploads
        .accept_http(session, original, path.to_path_buf())
        .await
    {
        Ok(value) => value,
        Err(err) => {
            tracing::error!(error = %err, "durable HTTP upload acceptance failed");
            let _ = tokio::fs::remove_file(&path).await;
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to durably store uploaded file",
            );
        }
    };
    let _ = tokio::fs::remove_file(&path).await;
    (
        StatusCode::ACCEPTED,
        Json(Accepted {
            status: "accepted",
            assignment_id,
            operation_id: receipt.operation_id,
        }),
    )
        .into_response()
}

#[async_trait::async_trait]
trait DurableWrite: AsyncWrite + Unpin + Send + Sync {
    async fn sync(&self) -> std::io::Result<()>;
}
#[async_trait::async_trait]
impl DurableWrite for tokio::fs::File {
    async fn sync(&self) -> std::io::Result<()> {
        self.sync_all().await
    }
}

async fn copy_upload(
    mut field: axum::extract::multipart::Field<'_>,
    output: &mut dyn DurableWrite,
    limit: usize,
) -> Result<(), UploadReadError> {
    let mut total = 0usize;
    loop {
        match field.chunk().await {
            Ok(Some(chunk)) => {
                total += chunk.len();
                if total > limit {
                    return Err(UploadReadError::too_large());
                }
                if output.write_all(&chunk).await.is_err() {
                    return Err(UploadReadError {
                        status: StatusCode::INTERNAL_SERVER_ERROR,
                        message: "Failed to process uploaded file",
                    });
                }
            }
            Ok(None) => break,
            Err(err) => return Err(UploadReadError::multipart(err)),
        }
    }
    if total == 0 {
        return Err(UploadReadError {
            status: StatusCode::BAD_REQUEST,
            message: "file part is required and must not be empty",
        });
    }
    if output.sync().await.is_err() {
        return Err(UploadReadError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Failed to durably store uploaded file",
        });
    }
    Ok(())
}

struct UploadReadError {
    status: StatusCode,
    message: &'static str,
}

impl UploadReadError {
    fn too_large() -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            message: "Upload exceeds the size limit",
        }
    }

    fn multipart(err: axum::extract::multipart::MultipartError) -> Self {
        if err.status() == StatusCode::PAYLOAD_TOO_LARGE {
            Self::too_large()
        } else {
            Self {
                status: StatusCode::BAD_REQUEST,
                message: "Invalid multipart request",
            }
        }
    }
}

fn temporary_upload(
    result: std::io::Result<tempfile::NamedTempFile>,
) -> Result<tempfile::NamedTempFile, UploadReadError> {
    result.map_err(|err| {
        tracing::error!(error = %err, "temp upload creation failed");
        UploadReadError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "Failed to process uploaded file",
        }
    })
}
impl IntoResponse for UploadReadError {
    fn into_response(self) -> Response {
        error(self.status, self.message)
    }
}

async fn upload_status(
    State(state): State<AppState>,
    AxumPath(operation_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let Some(username) =
        required_header(&headers, "X-Colombo-Username").filter(|value| !value.trim().is_empty())
    else {
        return error(
            StatusCode::BAD_REQUEST,
            "X-Colombo-Username header is required",
        );
    };
    let Some(password) = required_header(&headers, "X-Colombo-Password") else {
        return error(
            StatusCode::BAD_REQUEST,
            "X-Colombo-Password header is required",
        );
    };
    let authenticated = match authenticate_with(
        &state.metrics,
        true,
        db::tenant_by_username(&state.pool, &username),
        |tenant| {
            let password = &password;
            let cms = &state.cms;
            async move { cms.validate(&tenant, password, "validation_status").await }
        },
    )
    .await
    {
        Ok(session) => session,
        Err(response) => return *response,
    };
    let Ok(operation_id) = Uuid::parse_str(&operation_id) else {
        return error(StatusCode::NOT_FOUND, "Upload operation not found");
    };
    match state
        .uploads
        .receipt_for_assignment(
            operation_id,
            authenticated.tenant.id,
            authenticated.assignment_id,
        )
        .await
    {
        Ok(Some(receipt)) if receipt.state == UploadState::Expired => {
            (StatusCode::GONE, Json(receipt)).into_response()
        }
        Ok(Some(receipt)) => (StatusCode::OK, Json(receipt)).into_response(),
        Ok(None) => error(StatusCode::NOT_FOUND, "Upload operation not found"),
        Err(err) => {
            tracing::error!(error = %err, "upload receipt lookup failed");
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Upload receipt lookup failed",
            )
        }
    }
}

fn required_header(headers: &HeaderMap, name: &'static str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
}
fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(ErrorBody { error: message })).into_response()
}

/// `SELECT 1` against the pool. `/health` and the MCP `get_health` probe share it.
pub fn database_reachable(pool: &PgPool) -> ProbeFuture<'_> {
    Box::pin(async move {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(pool)
            .await
            .is_ok()
    })
}

async fn health(State(state): State<AppState>) -> Response {
    if database_reachable(&state.pool).await {
        (StatusCode::OK, Json(serde_json::json!({"status":"UP"}))).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"status":"DOWN"})),
        )
            .into_response()
    }
}

async fn prometheus(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let supplied = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if !metrics_authorized(&state.metrics_token, supplied) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    metrics_response(state.metrics.encode())
}

fn metrics_response(encoded: anyhow::Result<Vec<u8>>) -> Response {
    match encoded {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )
            .body(Body::from(body))
            .unwrap(),
        Err(err) => {
            tracing::error!(error = %err, "metrics encoding failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

fn metrics_authorized(expected: &str, supplied: &str) -> bool {
    !expected.is_empty() && supplied.as_bytes().ct_eq(expected.as_bytes()).unwrap_u8() == 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{self as support, AuthFault};
    use http_body_util::BodyExt;

    async fn attempt(
        fault: AuthFault,
        status: bool,
    ) -> (
        Result<crate::domain::SessionData, Box<Response>>,
        String,
        Arc<Metrics>,
    ) {
        let metrics = Metrics::new("http-auth-unit-test").unwrap();
        let (result, logs) = support::capture_auth(authenticate_with(
            &metrics,
            status,
            support::auth_lookup(fault),
            |tenant| support::auth_validate(metrics.clone(), fault, tenant, "planted-password"),
        ))
        .await;
        (result, logs, metrics)
    }

    async fn assert_response(response: Response, status: StatusCode, message: &str) {
        assert_eq!(response.status(), status);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"error":message})
        );
    }

    macro_rules! fault_test {
        ($name:ident, $fault:ident, $stage:literal, $reason:literal) => {
            #[tokio::test]
            async fn $name() {
                for status in [false, true] {
                    let (result, logs, metrics) = attempt(AuthFault::$fault, status).await;
                    support::assert_auth_diagnostic(
                        &metrics,
                        &logs,
                        "http_upload",
                        $stage,
                        $reason,
                    );
                    let response = match result {
                        Err(response) => *response,
                        Ok(_) => panic!("fault was accepted"),
                    };
                    let (code, message) = if matches!(AuthFault::$fault, AuthFault::Database) {
                        (StatusCode::INTERNAL_SERVER_ERROR, "Tenant lookup failed")
                    } else if status {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "Authentication unavailable",
                        )
                    } else {
                        (StatusCode::UNAUTHORIZED, "Invalid credentials")
                    };
                    assert_response(response, code, message).await;
                }
            }
        };
    }
    fault_test!(
        database_failure_propagates,
        Database,
        "tenant_lookup",
        "database"
    );
    fault_test!(
        connect_failure_propagates_and_redacts_reqwest_url,
        Connect,
        "cms_validation",
        "connect"
    );
    fault_test!(timeout_propagates, Timeout, "cms_validation", "timeout");
    fault_test!(redirect_propagates, Redirect, "cms_validation", "redirect");
    fault_test!(
        server_status_propagates,
        Server,
        "cms_validation",
        "http_5xx_503"
    );
    fault_test!(
        invalid_body_propagates,
        InvalidBody,
        "cms_validation",
        "invalid_body"
    );

    #[tokio::test]
    async fn denied_unknown_and_success_preserve_responses_and_log_levels() {
        for status in [false, true] {
            for fault in [
                AuthFault::Denied,
                AuthFault::UnknownUser,
                AuthFault::Success,
            ] {
                let (result, logs, _) = attempt(fault, status).await;
                if matches!(fault, AuthFault::Success) {
                    assert!(result.is_ok());
                } else {
                    let response = match result {
                        Err(response) => *response,
                        Ok(_) => panic!("rejected user accepted"),
                    };
                    let (code, message) = if matches!(fault, AuthFault::UnknownUser) && !status {
                        (StatusCode::NOT_FOUND, "No tenant registered for username")
                    } else {
                        (StatusCode::UNAUTHORIZED, "Invalid credentials")
                    };
                    assert_response(response, code, message).await;
                    assert!(logs.contains("INFO"));
                }
                assert!(!logs.contains("WARN"));
                for secret in support::AUTH_SECRETS {
                    assert!(!logs.contains(secret));
                }
            }
        }
    }
}

// Service-backed tests of this module live outside the source file.
#[cfg(test)]
include!("../tests/specs/http.db.spec.rs");
