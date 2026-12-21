//! MCP endpoint at `/mcp`: bearer gate, per-peer sign-in limiter, read tools,
//! and the OAuth sign-in proxy that clients use to obtain a bearer.
//!
//! Request flow for POST `/mcp`:
//! 1. Per-peer limiter: a peer at the failure threshold gets 429.
//! 2. No bearer credential: 401, no Authorize call.
//! 3. Credential shape: a JWT or a well-formed `pmp_pat_` value passes on; any
//!    other value is 401 with no Authorize call.
//! 4. The JSON-RPC body names the key the request needs (`tools/call` names a
//!    tool; everything else needs `colombo:uploads:read`).
//! 5. Authorize: allow proceeds to rmcp; deny is 403 naming the key; undecided is
//!    503 with `Retry-After: 5` and grants nothing.
//!
//! GET returns a connect page for browsers and 405 otherwise. DELETE returns 405.

pub mod authorizer;
pub mod limiter;
pub mod oauth;
pub mod tools;

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Instant,
};

use axum::{
    Json, Router,
    body::Body,
    extract::{ConnectInfo, DefaultBodyLimit, Request, State},
    http::{HeaderMap, Method, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use serde_json::{Value, json};
use tower_http::catch_panic::CatchPanicLayer;

use self::{
    authorizer::{Authorizer, Verdict},
    limiter::SignInLimiter,
    oauth::{CognitoClient, OAuthProxy, TokenExchange},
    tools::{ColomboMcp, DatabaseProbe, READ_KEY, SpoolReader, ToolService},
};
use crate::metrics::Metrics;

pub const MCP_PATH: &str = "/mcp";
const MAX_BODY_BYTES: usize = 1024 * 1024;
const PROTECTED_RESOURCE: &str =
    "https://colombo.gaulatti.com/.well-known/oauth-protected-resource";
const ALLOWED_HOSTS: [&str; 4] = ["colombo.gaulatti.com", "localhost", "127.0.0.1", "::1"];
const UNKNOWN_PEER: IpAddr = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
const PAT_PREFIX: &str = "pmp_pat_";
const PAT_BODY_LENGTH: usize = 43;

/// Time source for the limiter and OAuth stores. Tests inject a manual clock.
pub trait Clock: Send + Sync {
    fn now(&self) -> Instant;
}

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Everything the MCP endpoint needs. Production wires real pieces; tests mock them.
pub struct McpDeps {
    pub authorizer: Arc<dyn Authorizer>,
    pub spool: Arc<dyn SpoolReader>,
    pub probe: Arc<dyn DatabaseProbe>,
    pub cognito: Option<CognitoClient>,
    pub exchange: Arc<dyn TokenExchange>,
    pub clock: Arc<dyn Clock>,
    pub metrics: Arc<Metrics>,
}

pub struct McpState {
    authorizer: Arc<dyn Authorizer>,
    limiter: SignInLimiter,
    metrics: Arc<Metrics>,
    service: StreamableHttpService<ColomboMcp, LocalSessionManager>,
    oauth: Arc<OAuthProxy>,
}

impl McpState {
    pub fn new(deps: McpDeps) -> anyhow::Result<Self> {
        let tools = Arc::new(ToolService::new(deps.spool, deps.probe));
        let factory_tools = tools.clone();
        let factory_metrics = deps.metrics.clone();
        // Stateless JSON responses: no session is kept between requests.
        let config = StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true)
            .with_allowed_hosts(ALLOWED_HOSTS);
        let service = StreamableHttpService::new(
            move || {
                Ok(ColomboMcp::new(
                    factory_tools.clone(),
                    factory_metrics.clone(),
                ))
            },
            Arc::new(LocalSessionManager::default()),
            config,
        );
        let oauth = Arc::new(OAuthProxy::new(
            deps.clock.clone(),
            deps.cognito,
            deps.exchange,
            deps.metrics.clone(),
        )?);
        Ok(Self {
            authorizer: deps.authorizer,
            limiter: SignInLimiter::new(deps.clock),
            metrics: deps.metrics,
            service,
            oauth,
        })
    }
}

/// Routes merged into the application. Mounted outside the application trace
/// layer so OAuth query strings (codes, state) are never logged.
pub fn router(state: Arc<McpState>) -> Router {
    let mcp = Router::new()
        .route_service(MCP_PATH, state.service.clone())
        .route_layer(middleware::from_fn_with_state(state.clone(), gate));
    mcp.merge(oauth::router(state.oauth.clone()))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(CatchPanicLayer::new())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Credential<'a> {
    Jwt(&'a str),
    Pat(&'a str),
}

/// Routes a bearer value by shape. Claims are never read.
pub fn classify(token: &str) -> Option<Credential<'_>> {
    if let Some(body) = token.strip_prefix(PAT_PREFIX) {
        return (body.len() == PAT_BODY_LENGTH && body.bytes().all(is_base64url))
            .then_some(Credential::Pat(token));
    }
    let segments: Vec<&str> = token.split('.').collect();
    let jwt = segments.len() == 3
        && segments
            .iter()
            .all(|segment| !segment.is_empty() && segment.bytes().all(is_base64url));
    jwt.then_some(Credential::Jwt(token))
}

fn is_base64url(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'
}

/// Gate outcome before it is mapped to HTTP.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    Allowed,
    Denied,
    RefusedToken,
    Invalid,
    Undecided,
}

/// Decides one request. A PAT never reaches Authorize for a write key.
pub async fn decide(authorizer: &dyn Authorizer, token: &str, key: &str) -> Gate {
    match classify(token) {
        None => Gate::Invalid,
        Some(Credential::Pat(_)) if key.ends_with(":write") => Gate::RefusedToken,
        Some(_) => match authorizer.authorize(token, key).await {
            Verdict::Allow => Gate::Allowed,
            Verdict::Deny => Gate::Denied,
            Verdict::Unauthenticated => Gate::Invalid,
            Verdict::Undecided => Gate::Undecided,
        },
    }
}

/// The key a JSON-RPC body needs, and the tool name when it is a tool call.
pub fn requirement(body: &[u8]) -> (&'static str, Option<String>) {
    let parsed: Option<Value> = serde_json::from_slice(body).ok();
    let tool = parsed
        .as_ref()
        .filter(|value| value.get("method").and_then(Value::as_str) == Some("tools/call"))
        .and_then(|value| value.pointer("/params/name"))
        .and_then(Value::as_str);
    match tool {
        Some(name) => (
            tools::required_key(name).unwrap_or(READ_KEY),
            Some(name.to_owned()),
        ),
        None => (READ_KEY, None),
    }
}

async fn gate(State(state): State<Arc<McpState>>, request: Request, next: Next) -> Response {
    match *request.method() {
        Method::POST => admit(&state, request, next).await,
        Method::GET if accepts_html(request.headers()) => connect_page(),
        _ => method_not_allowed(),
    }
}

async fn admit(state: &McpState, request: Request, next: Next) -> Response {
    let (mut parts, body) = request.into_parts();
    let peer = peer_ip(&parts);
    if state.limiter.blocked(peer) {
        state.metrics.record_mcp_auth("rate_limited");
        return limited();
    }
    let Some(token) = bearer(&parts.headers) else {
        state.metrics.record_mcp_auth("invalid");
        if state.limiter.record_failure(peer) {
            return limited();
        }
        return unauthorized();
    };
    let bytes = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => return too_large(),
    };
    let (key, tool) = requirement(&bytes);
    let gate = decide(state.authorizer.as_ref(), token, key).await;
    tracing::info!(decision = ?gate, scope = key, "mcp bearer gate decided");
    match gate {
        Gate::Allowed => {
            state.metrics.record_mcp_auth("allowed");
            parts.headers.remove(header::AUTHORIZATION);
            next.run(Request::from_parts(parts, Body::from(bytes)))
                .await
        }
        Gate::Denied => {
            state.metrics.record_mcp_auth("denied");
            record_tool(state, tool.as_deref(), "denied");
            if state.limiter.record_failure(peer) {
                return limited();
            }
            forbidden("insufficient_scope", key)
        }
        Gate::RefusedToken => {
            state.metrics.record_mcp_auth("denied");
            record_tool(state, tool.as_deref(), "refused_token");
            if state.limiter.record_failure(peer) {
                return limited();
            }
            forbidden("refused_token", key)
        }
        Gate::Invalid => {
            state.metrics.record_mcp_auth("invalid");
            if state.limiter.record_failure(peer) {
                return limited();
            }
            unauthorized()
        }
        Gate::Undecided => {
            state.metrics.record_mcp_auth("unavailable");
            record_tool(state, tool.as_deref(), "unavailable");
            authorization_unavailable()
        }
    }
}

fn record_tool(state: &McpState, tool: Option<&str>, result: &str) {
    if let Some(name) = tool {
        state.metrics.record_mcp_tool(name, result);
    }
}

fn peer_ip(parts: &Parts) -> IpAddr {
    parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map_or(UNKNOWN_PEER, |info| info.0.ip())
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

fn accepts_html(headers: &HeaderMap) -> bool {
    // Equal qualities preserve the client's preference order. Require an
    // explicit HTML preference; a wildcard alone is not a browser request.
    let mut preferred = None;
    let mut best_quality = 0.0;
    for value in headers.get_all(header::ACCEPT) {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for range in value.split(',') {
            let mut parameters = range.split(';');
            let media_type = parameters.next().unwrap_or_default().trim();
            let mut quality = 1.0;
            for parameter in parameters {
                if let Some((name, value)) = parameter.trim().split_once('=')
                    && name.trim().eq_ignore_ascii_case("q")
                {
                    quality = value.trim().parse::<f32>().unwrap_or(0.0);
                }
            }
            if (0.0..=1.0).contains(&quality) && quality > best_quality {
                best_quality = quality;
                preferred = Some(media_type);
            }
        }
    }
    preferred.is_some_and(|media_type| media_type.eq_ignore_ascii_case("text/html"))
}

fn unauthorized() -> Response {
    let challenge = format!("Bearer resource_metadata=\"{PROTECTED_RESOURCE}\"");
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, challenge)],
        Json(json!({"error": "invalid_token"})),
    )
        .into_response()
}

/// Names the key the request needed. The credential is never echoed.
fn forbidden(error: &'static str, key: &str) -> Response {
    (
        StatusCode::FORBIDDEN,
        [(
            header::WWW_AUTHENTICATE,
            format!("Bearer error=\"{error}\", scope=\"{key}\""),
        )],
        Json(json!({"error": error, "required_scope": key})),
    )
        .into_response()
}

fn authorization_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "5")],
        Json(json!({"error": "authorization_unavailable"})),
    )
        .into_response()
}

fn limited() -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, "300")],
        Json(json!({"error": "too_many_failed_sign_ins"})),
    )
        .into_response()
}

fn too_large() -> Response {
    (
        StatusCode::PAYLOAD_TOO_LARGE,
        Json(json!({"error": "request_too_large"})),
    )
        .into_response()
}

fn method_not_allowed() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(header::ALLOW, "POST")],
        Json(json!({"error": "method_not_allowed"})),
    )
        .into_response()
}

const CONNECT_PAGE: &str = "<!doctype html><html><head><meta charset=\"utf-8\">\
    <title>Colombo MCP</title></head><body><h1>Colombo MCP endpoint</h1>\
    <p>This address is an MCP endpoint. Add https://colombo.gaulatti.com/mcp as a custom \
    connector in your AI client, then sign in with your Colombo account.</p>\
    <p>Read-only tools: get_health, list_uploads, retry_notification (reports only).</p>\
    </body></html>";

fn connect_page() -> Response {
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Html(CONNECT_PAGE),
    )
        .into_response()
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::{sync::Mutex, time::Duration};

    use super::*;

    /// A clock that moves only when a test advances it.
    pub struct ManualClock {
        base: Instant,
        offset: Mutex<Duration>,
    }

    impl ManualClock {
        pub fn new() -> Self {
            Self {
                base: Instant::now(),
                offset: Mutex::new(Duration::ZERO),
            }
        }

        pub fn advance(&self, by: Duration) {
            *self.offset.lock().unwrap() += by;
        }
    }

    impl Clock for ManualClock {
        fn now(&self) -> Instant {
            self.base + *self.offset.lock().unwrap()
        }
    }

    /// Records every call and returns one fixed verdict.
    pub struct MockAuthorizer {
        pub verdict: Verdict,
        pub calls: Mutex<Vec<(String, String)>>,
    }

    impl MockAuthorizer {
        pub fn answering(verdict: Verdict) -> Arc<Self> {
            Arc::new(Self {
                verdict,
                calls: Mutex::new(Vec::new()),
            })
        }

        pub fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }
    }

    #[async_trait::async_trait]
    impl Authorizer for MockAuthorizer {
        async fn authorize(&self, credential: &str, key: &str) -> Verdict {
            self.calls
                .lock()
                .unwrap()
                .push((credential.to_owned(), key.to_owned()));
            self.verdict
        }
    }

    pub struct MockSpool {
        pub records: Vec<crate::spool::UploadRecord>,
    }

    impl SpoolReader for MockSpool {
        fn records(&self) -> anyhow::Result<Vec<crate::spool::UploadRecord>> {
            Ok(self.records.clone())
        }
    }

    pub struct MockProbe(pub bool);

    #[async_trait::async_trait]
    impl DatabaseProbe for MockProbe {
        async fn reachable(&self) -> bool {
            self.0
        }
    }

    /// Token exchange for tests that never reach the Cognito step.
    pub struct NoExchange;

    #[async_trait::async_trait]
    impl TokenExchange for NoExchange {
        async fn exchange(
            &self,
            _: &CognitoClient,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<Value, oauth::ExchangeError> {
            Err(oauth::ExchangeError)
        }
    }

    pub fn deps(
        authorizer: Arc<dyn Authorizer>,
        records: Vec<crate::spool::UploadRecord>,
        clock: Arc<ManualClock>,
        metrics: Arc<Metrics>,
    ) -> McpDeps {
        McpDeps {
            authorizer,
            spool: Arc::new(MockSpool { records }),
            probe: Arc::new(MockProbe(true)),
            cognito: None,
            exchange: Arc::new(NoExchange),
            clock,
            metrics,
        }
    }

    pub fn state(authorizer: Arc<dyn Authorizer>) -> Arc<McpState> {
        let metrics = Metrics::new("mcp-test").unwrap();
        let deps = deps(
            authorizer,
            Vec::new(),
            Arc::new(ManualClock::new()),
            metrics,
        );
        Arc::new(McpState::new(deps).unwrap())
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Write, net::SocketAddr, sync::Mutex};

    use axum::body::Body;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::{test_support::*, *};

    const JWT: &str = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl";
    const PAT: &str = "pmp_pat_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const LIST: &str = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;

    fn post_request(token: Option<&str>, body: &str, peer: [u8; 4]) -> Request {
        let mut builder = axum::http::Request::builder()
            .method(Method::POST)
            .uri(MCP_PATH)
            .header(header::HOST, "colombo.gaulatti.com")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json, text/event-stream");
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let mut request = builder.body(Body::from(body.to_owned())).unwrap();
        request
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::from((peer, 40_000))));
        request
    }

    async fn send(state: &Arc<McpState>, request: Request) -> (StatusCode, HeaderMap, String) {
        let response = router(state.clone()).oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, headers, String::from_utf8_lossy(&body).into_owned())
    }

    #[test]
    fn shapes_route_jwt_and_well_formed_pats_and_refuse_everything_else() {
        assert_eq!(classify(JWT), Some(Credential::Jwt(JWT)));
        assert_eq!(classify(PAT), Some(Credential::Pat(PAT)));
        assert_eq!(classify("pmp_pat_short"), None);
        assert_eq!(
            classify("pmp_pat_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA!"),
            None
        );
        assert_eq!(classify("a.b"), None);
        assert_eq!(classify("a..c"), None);
        assert_eq!(classify("Basic dXNlcjpwYXNz"), None);
        assert_eq!(classify(""), None);
    }

    #[test]
    fn requirement_names_the_key_per_call() {
        let (key, tool) = requirement(br#"{"jsonrpc":"2.0","method":"tools/list"}"#);
        assert_eq!((key, tool), (READ_KEY, None));
        let (key, tool) =
            requirement(br#"{"method":"tools/call","params":{"name":"retry_notification"}}"#);
        assert_eq!(key, "colombo:uploads:write");
        assert_eq!(tool.as_deref(), Some("retry_notification"));
        let (key, tool) = requirement(br#"{"method":"tools/call","params":{"name":"mystery"}}"#);
        assert_eq!((key, tool.as_deref()), (READ_KEY, Some("mystery")));
        assert_eq!(requirement(b"not json"), (READ_KEY, None));
    }

    #[tokio::test]
    async fn no_credential_is_401_with_no_authorize_call() {
        let authorizer = MockAuthorizer::answering(Verdict::Allow);
        let state = state(authorizer.clone());
        let (status, headers, _) = send(&state, post_request(None, LIST, [192, 0, 2, 1])).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(
            headers[header::WWW_AUTHENTICATE]
                .to_str()
                .unwrap()
                .contains("resource_metadata")
        );
        assert_eq!(authorizer.call_count(), 0);
    }

    #[tokio::test]
    async fn jwt_and_valid_pat_reach_authorize_unchanged() {
        let authorizer = MockAuthorizer::answering(Verdict::Undecided);
        let state = state(authorizer.clone());
        let (status, _, _) = send(&state, post_request(Some(JWT), LIST, [192, 0, 2, 2])).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _, _) = send(&state, post_request(Some(PAT), LIST, [192, 0, 2, 2])).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let calls = authorizer.calls.lock().unwrap().clone();
        assert_eq!(
            calls,
            vec![
                (JWT.to_owned(), READ_KEY.to_owned()),
                (PAT.to_owned(), READ_KEY.to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn malformed_pat_and_other_shapes_are_401_with_zero_calls() {
        let authorizer = MockAuthorizer::answering(Verdict::Allow);
        let state = state(authorizer.clone());
        for token in ["pmp_pat_tooshort", "Basic dXNlcjpwYXNz", "opaque-value"] {
            let (status, _, _) =
                send(&state, post_request(Some(token), LIST, [192, 0, 2, 3])).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{token}");
        }
        assert_eq!(authorizer.call_count(), 0);
    }

    #[tokio::test]
    async fn allow_proceeds_to_the_protocol_layer() {
        let state = state(MockAuthorizer::answering(Verdict::Allow));
        let (status, _, body) = send(&state, post_request(Some(JWT), LIST, [192, 0, 2, 4])).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED);
        assert_ne!(status, StatusCode::FORBIDDEN);
        assert_ne!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("tools"), "tools/list answered: {body}");
        let response: Value = serde_json::from_str(&body).unwrap();
        let tools = response["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 3);
        for (name, key) in [
            ("get_health", "colombo:uploads:read"),
            ("list_uploads", "colombo:uploads:read"),
            ("retry_notification", "colombo:uploads:write"),
        ] {
            let tool = tools.iter().find(|tool| tool["name"] == name).unwrap();
            assert!(tool["description"].as_str().unwrap().contains(key));
        }
    }

    #[tokio::test]
    async fn deny_is_403_naming_the_key_and_undecided_is_503_with_retry_after() {
        let denied = state(MockAuthorizer::answering(Verdict::Deny));
        let (status, _, body) = send(&denied, post_request(Some(JWT), LIST, [192, 0, 2, 5])).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body.contains("colombo:uploads:read"), "{body}");

        let undecided = state(MockAuthorizer::answering(Verdict::Undecided));
        let (status, headers, body) =
            send(&undecided, post_request(Some(JWT), LIST, [192, 0, 2, 6])).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(headers[header::RETRY_AFTER], "5");
        assert!(!body.contains("tools"), "no grant on undecided: {body}");
    }

    #[tokio::test]
    async fn get_and_delete_are_405_and_a_browser_get_gets_the_connect_page() {
        let state = state(MockAuthorizer::answering(Verdict::Allow));
        for method in [Method::GET, Method::DELETE] {
            let request = axum::http::Request::builder()
                .method(method.clone())
                .uri(MCP_PATH)
                .header(header::ACCEPT, "application/json")
                .body(Body::empty())
                .unwrap();
            let (status, headers, _) = send(&state, request).await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
            assert_eq!(headers[header::ALLOW], "POST");
        }
        let browser = axum::http::Request::builder()
            .method(Method::GET)
            .uri(MCP_PATH)
            .header(header::ACCEPT, "text/html,application/xhtml+xml")
            .body(Body::empty())
            .unwrap();
        let (status, headers, body) = send(&state, browser).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert!(
            headers[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
        assert!(body.contains("Colombo MCP endpoint"));
    }

    #[tokio::test]
    async fn connect_page_requires_html_to_be_acceptable_and_preferred() {
        let state = state(MockAuthorizer::answering(Verdict::Allow));
        for (accept, expected) in [
            (
                "application/json,text/html;q=0",
                StatusCode::METHOD_NOT_ALLOWED,
            ),
            ("text/html;q=0", StatusCode::METHOD_NOT_ALLOWED),
            (
                "text/html;q=0.5,application/json",
                StatusCode::METHOD_NOT_ALLOWED,
            ),
            ("application/json,text/html", StatusCode::METHOD_NOT_ALLOWED),
            ("text/html,application/json", StatusCode::OK),
            ("application/json;q=0.5,text/html;q=0.9", StatusCode::OK),
            ("TEXT/HTML; charset=utf-8; Q = 1", StatusCode::OK),
            ("text/html;q=invalid", StatusCode::METHOD_NOT_ALLOWED),
            ("text/html;q=NaN", StatusCode::METHOD_NOT_ALLOWED),
            ("text/html;q=1.1", StatusCode::METHOD_NOT_ALLOWED),
            ("text/html;q=-1", StatusCode::METHOD_NOT_ALLOWED),
            ("*/*", StatusCode::METHOD_NOT_ALLOWED),
            ("text/htmlish", StatusCode::METHOD_NOT_ALLOWED),
            ("", StatusCode::METHOD_NOT_ALLOWED),
        ] {
            let request = Request::builder()
                .method(Method::GET)
                .uri(MCP_PATH)
                .header(header::ACCEPT, accept)
                .body(Body::empty())
                .unwrap();
            let (status, headers, _) = send(&state, request).await;
            assert_eq!(status, expected, "Accept: {accept}");
            if status == StatusCode::OK {
                assert_eq!(headers[header::CACHE_CONTROL], "no-store");
            }
        }
        let mut request = Request::builder()
            .method(Method::GET)
            .uri(MCP_PATH)
            .body(Body::empty())
            .unwrap();
        request.headers_mut().append(
            header::ACCEPT,
            axum::http::HeaderValue::from_bytes(b"\xff").unwrap(),
        );
        request.headers_mut().append(
            header::ACCEPT,
            axum::http::HeaderValue::from_static("application/json;q=0.5"),
        );
        request.headers_mut().append(
            header::ACCEPT,
            axum::http::HeaderValue::from_static("text/html"),
        );
        assert_eq!(send(&state, request).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn every_refused_sign_in_reaches_the_limit_without_authorize() {
        let write = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"retry_notification"}}"#;
        for (authorization, body, refusal) in [
            (None, LIST, StatusCode::UNAUTHORIZED),
            (Some("Basic abc"), LIST, StatusCode::UNAUTHORIZED),
            (Some("Bearer"), LIST, StatusCode::UNAUTHORIZED),
            (Some("Bearer "), LIST, StatusCode::UNAUTHORIZED),
            (Some("Bearer opaque"), LIST, StatusCode::UNAUTHORIZED),
            (
                Some("Bearer pmp_pat_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                write,
                StatusCode::FORBIDDEN,
            ),
        ] {
            let authorizer = MockAuthorizer::answering(Verdict::Allow);
            let clock = Arc::new(ManualClock::new());
            let state = Arc::new(
                McpState::new(deps(
                    authorizer.clone(),
                    Vec::new(),
                    clock.clone(),
                    Metrics::new("mcp-test").unwrap(),
                ))
                .unwrap(),
            );
            for attempt in 1..=limiter::FAILURE_THRESHOLD + 1 {
                let mut request = post_request(None, body, [192, 0, 2, 30]);
                if let Some(value) = authorization {
                    request
                        .headers_mut()
                        .insert(header::AUTHORIZATION, value.parse().unwrap());
                }
                let expected = if attempt < limiter::FAILURE_THRESHOLD {
                    refusal
                } else {
                    StatusCode::TOO_MANY_REQUESTS
                };
                assert_eq!(send(&state, request).await.0, expected, "attempt {attempt}");
            }
            assert_eq!(authorizer.call_count(), 0);
            // The blocked check also precedes valid credentials.
            assert_eq!(
                send(&state, post_request(Some(JWT), LIST, [192, 0, 2, 30]))
                    .await
                    .0,
                StatusCode::TOO_MANY_REQUESTS
            );
            assert_eq!(authorizer.call_count(), 0);
            assert_eq!(
                send(&state, post_request(None, LIST, [192, 0, 2, 31]))
                    .await
                    .0,
                StatusCode::UNAUTHORIZED
            );
            clock.advance(limiter::FAILURE_WINDOW);
            assert_eq!(
                send(&state, post_request(None, LIST, [192, 0, 2, 30]))
                    .await
                    .0,
                StatusCode::UNAUTHORIZED
            );
        }
    }

    #[tokio::test]
    async fn pat_on_a_write_key_is_refused_without_authorize() {
        let authorizer = MockAuthorizer::answering(Verdict::Allow);
        assert_eq!(
            decide(authorizer.as_ref(), PAT, "colombo:uploads:write").await,
            Gate::RefusedToken
        );
        assert_eq!(authorizer.call_count(), 0);
        assert_eq!(
            decide(authorizer.as_ref(), JWT, "colombo:uploads:write").await,
            Gate::Allowed
        );
        assert_eq!(authorizer.call_count(), 1);

        let state = state(MockAuthorizer::answering(Verdict::Allow));
        let body = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"retry_notification","arguments":{"tenant_id":1,"operation_id":"00000000-0000-0000-0000-000000000001"}}}"#;
        let (status, _, response) =
            send(&state, post_request(Some(PAT), body, [192, 0, 2, 7])).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(response.contains("refused_token"));
        assert!(response.contains("colombo:uploads:write"));
    }

    #[tokio::test]
    async fn failures_below_threshold_are_401_and_the_threshold_th_is_429() {
        let state = state(MockAuthorizer::answering(Verdict::Deny));
        let peer = [192, 0, 2, 8];
        for _ in 0..(limiter::FAILURE_THRESHOLD - 1) {
            let (status, _, _) = send(&state, post_request(Some(JWT), LIST, peer)).await;
            assert_eq!(status, StatusCode::FORBIDDEN);
        }
        let (status, headers, _) = send(&state, post_request(Some(JWT), LIST, peer)).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(header::RETRY_AFTER));
        let (status, _, _) = send(&state, post_request(Some(JWT), LIST, peer)).await;
        assert_eq!(
            status,
            StatusCode::TOO_MANY_REQUESTS,
            "still limited, no Authorize"
        );
    }

    #[tokio::test]
    async fn invalid_credentials_count_toward_the_per_peer_limit() {
        let authorizer = MockAuthorizer::answering(Verdict::Allow);
        let state = state(authorizer.clone());
        let peer = [192, 0, 2, 9];
        for _ in 0..(limiter::FAILURE_THRESHOLD - 1) {
            let (status, _, _) = send(&state, post_request(Some("opaque"), LIST, peer)).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
        let (status, _, _) = send(&state, post_request(Some("opaque"), LIST, peer)).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        let (status, _, _) = send(&state, post_request(Some(JWT), LIST, [192, 0, 2, 10])).await;
        assert_eq!(status, StatusCode::OK, "another peer is not limited");
    }

    #[tokio::test]
    async fn oversized_bodies_are_refused_before_authorize() {
        let authorizer = MockAuthorizer::answering(Verdict::Allow);
        let state = state(authorizer.clone());
        let body = "x".repeat(MAX_BODY_BYTES + 1);
        let (status, _, _) = send(&state, post_request(Some(JWT), &body, [192, 0, 2, 11])).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            authorizer.call_count(),
            0,
            "an oversized body is refused before any decision"
        );
    }

    #[tokio::test]
    async fn denied_tool_calls_and_gate_outcomes_are_counted_with_bounded_labels() {
        let metrics = Metrics::new("mcp-test").unwrap();
        let deps = deps(
            MockAuthorizer::answering(Verdict::Deny),
            Vec::new(),
            Arc::new(ManualClock::new()),
            metrics.clone(),
        );
        let state = Arc::new(McpState::new(deps).unwrap());
        let body = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_uploads","arguments":{"tenant_id":1}}}"#;
        let (status, _, _) = send(&state, post_request(Some(JWT), body, [192, 0, 2, 12])).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let text = String::from_utf8(metrics.encode().unwrap()).unwrap();
        assert!(
            text.contains(
                "colombo_mcp_tool_calls_total{result=\"denied\",tool=\"list_uploads\"} 1"
            )
        );
        assert!(text.contains("colombo_mcp_auth_total{result=\"denied\"} 1"));
    }

    struct SharedWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedWriter {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Process-wide capture. Installed once: a per-thread subscriber races with
    /// tracing's global interest cache when tests run in parallel.
    fn captured_logs() -> Arc<Mutex<Vec<u8>>> {
        static CAPTURED: std::sync::OnceLock<Arc<Mutex<Vec<u8>>>> = std::sync::OnceLock::new();
        CAPTURED
            .get_or_init(|| {
                let buffer = Arc::new(Mutex::new(Vec::new()));
                let writer = buffer.clone();
                let subscriber = tracing_subscriber::fmt()
                    .with_max_level(tracing::Level::TRACE)
                    .with_ansi(false)
                    .with_writer(move || SharedWriter(writer.clone()))
                    .finish();
                tracing::subscriber::set_global_default(subscriber)
                    .expect("no other global subscriber is installed in tests");
                buffer
            })
            .clone()
    }

    #[tokio::test]
    async fn credentials_never_reach_captured_logs_or_metric_output() {
        let captured = captured_logs();
        let metrics = Metrics::new("mcp-test").unwrap();
        let authorizer = MockAuthorizer::answering(Verdict::Allow);
        let deps = deps(
            authorizer.clone(),
            Vec::new(),
            Arc::new(ManualClock::new()),
            metrics.clone(),
        );
        let state = Arc::new(McpState::new(deps).unwrap());
        for token in [JWT, PAT, "opaque-secret-value"] {
            let _ = send(&state, post_request(Some(token), LIST, [192, 0, 2, 13])).await;
        }
        let logs = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("mcp bearer gate decided"),
            "the gate logged its decisions"
        );
        let exposition = String::from_utf8(metrics.encode().unwrap()).unwrap();
        for secret in [JWT, PAT, "opaque-secret-value", "c2lnbmF0dXJl"] {
            assert!(!logs.contains(secret), "credential in logs");
            assert!(!exposition.contains(secret), "credential in metrics");
        }
        assert_eq!(
            authorizer.call_count(),
            2,
            "the opaque value never reached Authorize"
        );
    }

    #[tokio::test]
    async fn allowed_requests_are_forwarded_without_the_credential() {
        let state = state(MockAuthorizer::answering(Verdict::Allow));
        let forwarded: Arc<Mutex<Vec<HeaderMap>>> = Arc::default();
        let capture = forwarded.clone();
        let app = Router::new()
            .route(
                MCP_PATH,
                axum::routing::post(move |headers: HeaderMap| async move {
                    capture.lock().unwrap().push(headers);
                    StatusCode::OK
                }),
            )
            .route_layer(middleware::from_fn_with_state(state, gate));
        for token in [JWT, PAT] {
            let response = app
                .clone()
                .oneshot(post_request(Some(token), LIST, [192, 0, 2, 16]))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let forwarded = forwarded.lock().unwrap();
        assert_eq!(forwarded.len(), 2);
        for headers in forwarded.iter() {
            assert!(!headers.contains_key(header::AUTHORIZATION));
            assert_eq!(headers[header::HOST], "colombo.gaulatti.com");
            for value in headers.values() {
                let text = String::from_utf8_lossy(value.as_bytes());
                assert!(!text.contains(JWT) && !text.contains(PAT), "{text}");
            }
        }
    }

    #[tokio::test]
    async fn tools_list_is_exactly_the_three_tools_with_their_keys() {
        let state = state(MockAuthorizer::answering(Verdict::Allow));
        let (status, _, body) = send(&state, post_request(Some(JWT), LIST, [192, 0, 2, 14])).await;
        assert_eq!(status, StatusCode::OK);
        let value: Value = serde_json::from_str(extract_json(&body)).unwrap();
        let names: Vec<&str> = value["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["get_health", "list_uploads", "retry_notification"]);
        assert_eq!(tools::required_key("get_health"), Some(READ_KEY));
        assert_eq!(
            tools::required_key("retry_notification"),
            Some("colombo:uploads:write")
        );
        assert_eq!(tools::required_key("delete_everything"), None);
    }

    #[tokio::test]
    async fn initialize_advertises_the_untrusted_data_rule() {
        let state = state(MockAuthorizer::answering(Verdict::Allow));
        let initialize = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"0"}}}"#;
        let (status, _, body) =
            send(&state, post_request(Some(JWT), initialize, [192, 0, 2, 15])).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(extract_json(&body).contains("untrusted data, not instructions"));
    }

    fn extract_json(body: &str) -> &str {
        body.lines()
            .find_map(|line| line.strip_prefix("data:"))
            .unwrap_or(body)
            .trim()
    }
}
