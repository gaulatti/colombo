//! OAuth sign-in proxy for MCP clients.
//!
//! Clients sign in through Colombo, which signs them in through Cognito. The
//! proxy keeps two PKCE pairs: the client's challenge (checked at `/oauth/token`)
//! and its own verifier toward Cognito (checked by Cognito at the token
//! exchange). Pending sign-ins live ten minutes; issued codes live sixty seconds
//! and are single-use. Stores are in memory, capped at [`STORE_CAP`] live
//! entries each, and refuse new entries with 503 at the cap. Cognito tokens are
//! passed through to the client and never logged.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::{
    Form, Json, Router,
    extract::{Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use url::Url;

use super::{
    Clock,
    tools::{READ_KEY, WRITE_KEY},
};
use crate::metrics::Metrics;

pub const PUBLIC_ORIGIN: &str = "https://colombo.gaulatti.com";
pub const CALLBACK_URI: &str = "https://colombo.gaulatti.com/oauth/callback";
pub const PENDING_TTL: Duration = Duration::from_secs(600);
pub const CODE_TTL: Duration = Duration::from_secs(60);
pub const STORE_CAP: usize = 1000;
const CONSENT_COOKIE: &str = "colombo_oauth_consent";
/// Ties `/oauth/callback` to the browser that started the sign-in. SameSite=Lax:
/// a Strict cookie is not sent on Cognito's cross-site redirect back.
const BINDING_COOKIE: &str = "colombo_oauth_binding";
const COGNITO_SCOPE: &str = "openid";
const MAX_REDIRECT_URIS: usize = 10;

/// HTTPS callbacks that get a consent page before Cognito sign-in.
pub const ALLOWED_HTTPS_HOSTS: [&str; 4] =
    ["chatgpt.com", "claude.ai", "claude.com", "www.cursor.com"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CognitoClient {
    pub domain: String,
    pub client_id: String,
}

#[derive(Debug, thiserror::Error)]
#[error("cognito token exchange failed")]
pub struct ExchangeError;

/// Cognito token endpoint. Tests substitute a mock; production uses [`CognitoHttp`].
#[async_trait]
pub trait TokenExchange: Send + Sync {
    async fn exchange(
        &self,
        cognito: &CognitoClient,
        code: &str,
        redirect_uri: &str,
        verifier: &str,
    ) -> Result<Value, ExchangeError>;
}

/// One form POST: the HTTP send seam under [`CognitoHttp`]. Returns the status
/// code and body. Tests substitute a mock that opens no socket.
#[async_trait]
pub trait FormPost: Send + Sync {
    async fn post_form(&self, url: &str, body: String) -> Result<(u16, Vec<u8>), ExchangeError>;
}

/// Production form sender over reqwest. Redirects are not followed.
pub struct ReqwestForm(reqwest::Client);

impl ReqwestForm {
    pub fn new() -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self(client))
    }
}

#[async_trait]
impl FormPost for ReqwestForm {
    async fn post_form(&self, url: &str, body: String) -> Result<(u16, Vec<u8>), ExchangeError> {
        let response = self
            .0
            .post(url)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(|_| ExchangeError)?;
        let status = response.status().as_u16();
        let body = response.bytes().await.map_err(|_| ExchangeError)?;
        Ok((status, body.to_vec()))
    }
}

/// Authorization-code exchange against the Cognito token endpoint (public
/// client, PKCE, no secret).
pub struct CognitoHttp<P = ReqwestForm> {
    poster: P,
}

impl CognitoHttp {
    pub fn new() -> anyhow::Result<Self> {
        Ok(Self::with_poster(ReqwestForm::new()?))
    }
}

impl<P: FormPost> CognitoHttp<P> {
    pub fn with_poster(poster: P) -> Self {
        Self { poster }
    }
}

#[async_trait]
impl<P: FormPost> TokenExchange for CognitoHttp<P> {
    async fn exchange(
        &self,
        cognito: &CognitoClient,
        code: &str,
        redirect_uri: &str,
        verifier: &str,
    ) -> Result<Value, ExchangeError> {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "authorization_code")
            .append_pair("client_id", &cognito.client_id)
            .append_pair("code", code)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("code_verifier", verifier)
            .finish();
        let url = format!("https://{}/oauth2/token", cognito.domain);
        let (status, reply) = self.poster.post_form(&url, body).await?;
        if !(200..300).contains(&status) {
            return Err(ExchangeError);
        }
        serde_json::from_slice::<serde_json::Map<String, Value>>(&reply)
            .map(Value::Object)
            .map_err(|_| ExchangeError)
    }
}

struct Pending {
    client_redirect: String,
    client_target: Url,
    binding: String,
    client_state: Option<String>,
    client_challenge: String,
    cognito_verifier: String,
    created: Instant,
}

struct Issued {
    client_redirect: String,
    client_challenge: String,
    tokens: Value,
    created: Instant,
    used: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Callback {
    Loopback,
    /// An allowlisted HTTPS callback, with its host for the consent page.
    AllowlistedHttps(String),
}

/// Parses a client callback. Anything not loopback HTTP or an allowlisted HTTPS
/// host is refused (`None`).
fn parse_callback(raw: &str) -> Option<(Callback, Url)> {
    let url = Url::parse(raw).ok()?;
    let kind = match (url.scheme(), url.host_str()) {
        ("http", Some("127.0.0.1" | "localhost" | "[::1]")) => Callback::Loopback,
        ("https", Some(host)) if ALLOWED_HTTPS_HOSTS.contains(&host) => {
            Callback::AllowlistedHttps(host.to_owned())
        }
        _ => return None,
    };
    Some((kind, url))
}

pub struct OAuthProxy {
    clock: Arc<dyn Clock>,
    cognito: Option<CognitoClient>,
    exchange: Arc<dyn TokenExchange>,
    mac_key: [u8; 32],
    metrics: Arc<Metrics>,
    pending: Mutex<HashMap<String, Pending>>,
    codes: Mutex<HashMap<String, Issued>>,
}

impl OAuthProxy {
    /// Builds the proxy. The HMAC key is drawn from the OS RNG at process start.
    pub fn new(
        clock: Arc<dyn Clock>,
        cognito: Option<CognitoClient>,
        exchange: Arc<dyn TokenExchange>,
        metrics: Arc<Metrics>,
    ) -> anyhow::Result<Self> {
        let mut mac_key = [0_u8; 32];
        getrandom::fill(&mut mac_key)
            .map_err(|error| anyhow::anyhow!("OS random source unavailable: {error}"))?;
        Ok(Self::with_key(clock, cognito, exchange, metrics, mac_key))
    }

    fn with_key(
        clock: Arc<dyn Clock>,
        cognito: Option<CognitoClient>,
        exchange: Arc<dyn TokenExchange>,
        metrics: Arc<Metrics>,
        mac_key: [u8; 32],
    ) -> Self {
        Self {
            clock,
            cognito,
            exchange,
            mac_key,
            metrics,
            pending: Mutex::new(HashMap::new()),
            codes: Mutex::new(HashMap::new()),
        }
    }

    fn record(&self, step: &str, result: &str) {
        self.metrics.record_mcp_oauth(step, result);
    }

    fn mac(&self, pending_id: &str, nonce: &str) -> String {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.mac_key).expect("HMAC accepts any key length");
        mac.update(pending_id.as_bytes());
        mac.update(b"|");
        mac.update(nonce.as_bytes());
        hex(&mac.finalize().into_bytes())
    }
}

pub fn router(proxy: Arc<OAuthProxy>) -> Router {
    Router::new()
        .route(
            "/.well-known/oauth-protected-resource",
            get(protected_resource),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(protected_resource),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(authorization_server),
        )
        .route("/register", post(register))
        .route("/oauth/authorize", get(authorize))
        .route("/oauth/consent", post(consent))
        .route("/oauth/callback", get(callback))
        .route("/oauth/token", post(token))
        .with_state(proxy)
}

async fn protected_resource(State(proxy): State<Arc<OAuthProxy>>) -> Response {
    proxy.record("discovery", "success");
    Json(json!({
        "resource": format!("{PUBLIC_ORIGIN}/mcp"),
        "authorization_servers": [PUBLIC_ORIGIN],
        "bearer_methods_supported": ["header"],
        "scopes_supported": [READ_KEY, WRITE_KEY]
    }))
    .into_response()
}

async fn authorization_server(State(proxy): State<Arc<OAuthProxy>>) -> Response {
    proxy.record("discovery", "success");
    Json(json!({
        "issuer": PUBLIC_ORIGIN,
        "authorization_endpoint": format!("{PUBLIC_ORIGIN}/oauth/authorize"),
        "token_endpoint": format!("{PUBLIC_ORIGIN}/oauth/token"),
        "registration_endpoint": format!("{PUBLIC_ORIGIN}/register"),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
        "scopes_supported": [READ_KEY, WRITE_KEY]
    }))
    .into_response()
}

#[derive(Deserialize)]
struct RegisterRequest {
    redirect_uris: Vec<String>,
}

/// Stateless registration: issues a client identifier and echoes the validated
/// redirect URIs. Nothing is stored, so the identifier is not checked later.
async fn register(
    State(proxy): State<Arc<OAuthProxy>>,
    Json(request): Json<RegisterRequest>,
) -> Response {
    let valid = !request.redirect_uris.is_empty()
        && request.redirect_uris.len() <= MAX_REDIRECT_URIS
        && request
            .redirect_uris
            .iter()
            .all(|uri| parse_callback(uri).is_some());
    if !valid {
        proxy.record("register", "refused");
        return oauth_error(StatusCode::BAD_REQUEST, "invalid_redirect_uri");
    }
    proxy.record("register", "success");
    let client_id = random_token();
    (
        StatusCode::CREATED,
        Json(json!({
            "client_id": client_id,
            "redirect_uris": request.redirect_uris,
            "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code"],
            "response_types": ["code"]
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub struct AuthorizeQuery {
    response_type: Option<String>,
    client_id: Option<String>,
    redirect_uri: Option<String>,
    state: Option<String>,
    code_challenge: Option<String>,
    code_challenge_method: Option<String>,
}

async fn authorize(
    State(proxy): State<Arc<OAuthProxy>>,
    Query(query): Query<AuthorizeQuery>,
) -> Response {
    match start_sign_in(&proxy, &query) {
        Ok(started) => {
            proxy.record("authorize", "success");
            let mut response = match &started.consent_host {
                Some(host) => consent_page(host),
                None => cognito_redirect(started.cognito, &started.pending_id, &started.verifier),
            };
            response
                .headers_mut()
                .append(header::SET_COOKIE, binding_cookie(&started.binding));
            response
        }
        Err(error) => {
            proxy.record("authorize", error.result());
            error.response()
        }
    }
}

/// A pending sign-in that was just stored.
struct Started<'a> {
    cognito: &'a CognitoClient,
    pending_id: String,
    verifier: String,
    binding: String,
    /// Set for allowlisted HTTPS callbacks, which see a consent page first.
    consent_host: Option<String>,
}

fn start_sign_in<'a>(
    proxy: &'a OAuthProxy,
    query: &AuthorizeQuery,
) -> Result<Started<'a>, Refusal> {
    let challenge_ok = query.code_challenge_method.as_deref() == Some("S256")
        && query
            .code_challenge
            .as_deref()
            .is_some_and(|value| (43..=128).contains(&value.len()) && is_unreserved(value));
    if query.response_type.as_deref() != Some("code")
        || query.client_id.as_deref().is_none_or(str::is_empty)
        || !challenge_ok
    {
        return Err(Refusal::Bad);
    }
    let raw_redirect = query.redirect_uri.as_deref().unwrap_or_default();
    let (kind, client_target) = parse_callback(raw_redirect).ok_or(Refusal::Bad)?;
    let cognito = proxy.cognito.as_ref().ok_or(Refusal::Unavailable)?;
    let now = proxy.clock.now();
    let mut pending = proxy.pending.lock().expect("pending lock");
    pending.retain(|_, entry| now.saturating_duration_since(entry.created) < PENDING_TTL);
    if pending.len() >= STORE_CAP {
        return Err(Refusal::Unavailable);
    }
    let started = Started {
        cognito,
        pending_id: random_token(),
        verifier: random_token(),
        binding: random_token(),
        consent_host: match kind {
            Callback::AllowlistedHttps(host) => Some(host),
            Callback::Loopback => None,
        },
    };
    pending.insert(
        started.pending_id.clone(),
        Pending {
            client_redirect: raw_redirect.to_owned(),
            client_target,
            binding: started.binding.clone(),
            client_state: query.state.clone(),
            client_challenge: query.code_challenge.clone().unwrap_or_default(),
            cognito_verifier: started.verifier.clone(),
            created: now,
        },
    );
    Ok(started)
}

/// Reasons `/oauth/authorize` or `/oauth/consent` refuses a request.
enum Refusal {
    Bad,
    Unavailable,
}

impl Refusal {
    fn result(&self) -> &'static str {
        match self {
            Self::Bad => "refused",
            Self::Unavailable => "error",
        }
    }

    fn response(&self) -> Response {
        match self {
            Self::Bad => oauth_error(StatusCode::BAD_REQUEST, "invalid_request"),
            Self::Unavailable => {
                oauth_error(StatusCode::SERVICE_UNAVAILABLE, "temporarily_unavailable")
            }
        }
    }
}

fn binding_cookie(value: &str) -> HeaderValue {
    HeaderValue::try_from(format!(
        "{BINDING_COOKIE}={value}; Path=/oauth; HttpOnly; Secure; SameSite=Lax; Max-Age={}",
        PENDING_TTL.as_secs()
    ))
    .expect("random tokens are valid header text")
}

fn cognito_redirect(cognito: &CognitoClient, pending_id: &str, verifier: &str) -> Response {
    let mut url = Url::parse(&format!("https://{}/oauth2/authorize", cognito.domain))
        .expect("validated Cognito domain forms a URL");
    url.query_pairs_mut()
        .append_pair("client_id", &cognito.client_id)
        .append_pair("response_type", "code")
        .append_pair("redirect_uri", CALLBACK_URI)
        .append_pair("scope", COGNITO_SCOPE)
        .append_pair("state", pending_id)
        .append_pair("code_challenge", &s256(verifier))
        .append_pair("code_challenge_method", "S256");
    see_other(url.as_str())
}

/// The consent page. The pinned frame has no form and no way to send a POST,
/// and a link to `POST /oauth/consent` would be a GET, so the page offers no
/// continue action. The consent nonce cookie is still set as before.
fn consent_page(host: &str) -> Response {
    let nonce = random_token();
    let title = format!("Connect {host} to Colombo");
    let body = format!(
        "<p><strong>{}</strong> is asking to use Colombo as you.</p><p class=\"note\">If you did not start this from a client, close this page.</p>",
        html_escape(host),
    );
    let body = pinned_page("consent", &title, &body);
    let cookie = format!(
        "{CONSENT_COOKIE}={nonce}; Path=/oauth; HttpOnly; Secure; SameSite=Strict; Max-Age={}",
        PENDING_TTL.as_secs()
    );
    (
        StatusCode::OK,
        [
            (header::SET_COOKIE, cookie),
            (header::CACHE_CONTROL, "no-store".to_owned()),
        ],
        Html(body),
    )
        .into_response()
}

pub(super) fn connect_page(endpoint: &str) -> String {
    let title = "Colombo MCP server";
    let body = format!(
        "<p>This address is the MCP endpoint for Colombo. It is not a web page to use.</p><p>Add <code>{}</code> as a custom connector in your MCP client, then sign in when the client asks.</p>",
        html_escape(endpoint),
    );
    pinned_page("connect", title, &body)
}

/// The one document every MCP sign-in HTML page renders through. Four slots
/// are filled: `{{PRODUCT}}`, `{{KIND}}`, `{{TITLE}}` and `{{BODY}}`.
const PINNED_FRAME: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex">
<meta name="color-scheme" content="light dark">
<title>{{TITLE}} · {{PRODUCT}}</title>
<style>
:root{--bg:#f9f6f2;--card:#ffffff;--text:#2d2d2d;--muted:#595959;--line:rgba(230,213,184,.7);--accent:#2c5784;--on-accent:#ffffff;--warn:#a65d57;--shadow:0 2px 5px rgba(26,55,77,.045),0 18px 42px -22px rgba(26,55,77,.24)}
@media (prefers-color-scheme:dark){:root{--bg:#0d1821;--card:#182533;--text:#f0f4f8;--muted:#b8c5d6;--line:rgba(184,197,214,.18);--accent:#5ba3f5;--on-accent:#0d1821;--warn:#d47b75;--shadow:none}}
*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:grid;place-items:center;padding:24px;background:var(--bg);color:var(--text);font:14px/1.55 'Encode Sans',ui-sans-serif,system-ui,sans-serif;-webkit-font-smoothing:antialiased}
main{width:100%;max-width:420px;padding:32px;background:var(--card);border:1px solid var(--line);border-radius:12px;box-shadow:var(--shadow)}
.product{margin:0 0 24px;font-size:11px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--muted)}
h1{margin:0 0 12px;font-size:20px;line-height:1.3;font-weight:600;letter-spacing:-.02em}
p{margin:0 0 12px;color:var(--muted)}
p strong,code{color:var(--text)}
code{font:13px ui-monospace,'SF Mono',Menlo,Consolas,monospace;overflow-wrap:anywhere}
.action{display:block;margin:24px 0 0;padding:0 16px;height:40px;line-height:40px;text-align:center;font-weight:600;text-decoration:none;color:var(--on-accent);background:var(--accent);border-radius:7px}
.action:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.note{margin:24px 0 0;padding-top:16px;border-top:1px solid var(--line);font-size:12px}
main[data-kind="refused"] h1,main[data-kind="unavailable"] h1{color:var(--warn)}
</style>
</head>
<body>
<main data-kind="{{KIND}}">
<p class="product">{{PRODUCT}}</p>
<h1>{{TITLE}}</h1>
{{BODY}}
</main>
</body>
</html>"#;

const PRODUCT: &str = "Colombo";

/// Renders one sign-in page through the pinned frame. `title` is escaped here;
/// `body` is markup built by the caller from escaped values only. Slots are
/// filled in one pass per slot with the body inserted last, so no inserted
/// value is scanned for another slot marker.
fn pinned_page(kind: &str, title: &str, body: &str) -> String {
    let (head, tail) = PINNED_FRAME
        .split_once("{{BODY}}")
        .expect("the pinned frame has a body slot");
    let head = head
        .replace("{{KIND}}", kind)
        .replace("{{PRODUCT}}", PRODUCT)
        .replace("{{TITLE}}", &html_escape(title));
    format!("{head}{body}{tail}")
}

#[derive(Deserialize)]
pub struct ConsentForm {
    pending: String,
    nonce: String,
    mac: String,
}

async fn consent(
    State(proxy): State<Arc<OAuthProxy>>,
    headers: HeaderMap,
    Form(form): Form<ConsentForm>,
) -> Response {
    match confirm_consent(&proxy, &headers, &form) {
        Ok((cognito, verifier)) => {
            proxy.record("authorize", "success");
            cognito_redirect(cognito, &form.pending, &verifier)
        }
        Err(refusal) => {
            proxy.record("authorize", refusal.result());
            refusal.response()
        }
    }
}

/// Checks the consent nonce cookie and HMAC, and returns the Cognito client and
/// the proxy's PKCE verifier for the still-live pending sign-in.
fn confirm_consent<'a>(
    proxy: &'a OAuthProxy,
    headers: &HeaderMap,
    form: &ConsentForm,
) -> Result<(&'a CognitoClient, String), Refusal> {
    let cognito = proxy.cognito.as_ref().ok_or(Refusal::Unavailable)?;
    let bound = cookie_value(headers, CONSENT_COOKIE)
        .is_some_and(|value| bool::from(value.as_bytes().ct_eq(form.nonce.as_bytes())));
    if !bound {
        return Err(Refusal::Bad);
    }
    let expected = proxy.mac(&form.pending, &form.nonce);
    if !bool::from(expected.as_bytes().ct_eq(form.mac.as_bytes())) {
        return Err(Refusal::Bad);
    }
    let now = proxy.clock.now();
    let pending = proxy.pending.lock().expect("pending lock");
    match pending.get(&form.pending) {
        Some(entry) if now.saturating_duration_since(entry.created) < PENDING_TTL => {
            Ok((cognito, entry.cognito_verifier.clone()))
        }
        _ => Err(Refusal::Bad),
    }
}

fn cookie_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

#[derive(Deserialize)]
pub struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

async fn callback(
    State(proxy): State<Arc<OAuthProxy>>,
    headers: HeaderMap,
    Query(query): Query<CallbackQuery>,
) -> Response {
    match finish_sign_in(&proxy, &headers, query).await {
        Ok(location) => {
            proxy.record("callback", "success");
            let mut response = see_other(&location);
            response
                .headers_mut()
                .append(header::SET_COOKIE, binding_cookie_cleared());
            response
        }
        Err(Failure::Refused) => {
            proxy.record("callback", "refused");
            oauth_error(StatusCode::BAD_REQUEST, "invalid_request")
        }
        Err(Failure::Expired) => {
            proxy.record("callback", "expired");
            oauth_error(StatusCode::BAD_REQUEST, "invalid_request")
        }
        Err(Failure::Unavailable) => {
            proxy.record("callback", "error");
            oauth_error(StatusCode::SERVICE_UNAVAILABLE, "temporarily_unavailable")
        }
        Err(Failure::Exchange) => {
            proxy.record("callback", "error");
            oauth_error(StatusCode::BAD_GATEWAY, "temporarily_unavailable")
        }
    }
}

enum Failure {
    Refused,
    Expired,
    Unavailable,
    Exchange,
}

fn binding_cookie_cleared() -> HeaderValue {
    HeaderValue::from_static(
        "colombo_oauth_binding=; Path=/oauth; HttpOnly; Secure; SameSite=Lax; Max-Age=0",
    )
}

/// Completes a sign-in. The pending entry is consumed on first use, and the
/// browser must present the binding cookie set when the sign-in started, so a
/// Cognito URL handed to another browser cannot complete someone else's sign-in.
async fn finish_sign_in(
    proxy: &OAuthProxy,
    headers: &HeaderMap,
    query: CallbackQuery,
) -> Result<String, Failure> {
    let cognito = proxy.cognito.as_ref().ok_or(Failure::Unavailable)?;
    if query.error.is_some() {
        return Err(Failure::Refused);
    }
    let (Some(code), Some(state)) = (query.code, query.state) else {
        return Err(Failure::Refused);
    };
    let now = proxy.clock.now();
    let entry = proxy
        .pending
        .lock()
        .expect("pending lock")
        .remove(&state)
        .ok_or(Failure::Refused)?;
    let bound = cookie_value(headers, BINDING_COOKIE)
        .is_some_and(|value| bool::from(value.as_bytes().ct_eq(entry.binding.as_bytes())));
    if !bound {
        return Err(Failure::Refused);
    }
    if now.saturating_duration_since(entry.created) >= PENDING_TTL {
        return Err(Failure::Expired);
    }
    let tokens = proxy
        .exchange
        .exchange(cognito, &code, CALLBACK_URI, &entry.cognito_verifier)
        .await
        .map_err(|_| Failure::Exchange)?;
    let client_code = random_token();
    {
        let mut codes = proxy.codes.lock().expect("codes lock");
        codes.retain(|_, issued| now.saturating_duration_since(issued.created) < CODE_TTL);
        if codes.len() >= STORE_CAP {
            return Err(Failure::Unavailable);
        }
        codes.insert(
            client_code.clone(),
            Issued {
                client_redirect: entry.client_redirect,
                client_challenge: entry.client_challenge,
                tokens,
                created: now,
                used: false,
            },
        );
    }
    let mut location = entry.client_target;
    {
        let mut pairs = location.query_pairs_mut();
        pairs.append_pair("code", &client_code);
        if let Some(client_state) = entry.client_state.as_deref() {
            pairs.append_pair("state", client_state);
        }
    }
    Ok(location.into())
}

#[derive(Deserialize)]
pub struct TokenForm {
    grant_type: Option<String>,
    code: Option<String>,
    redirect_uri: Option<String>,
    code_verifier: Option<String>,
}

async fn token(State(proxy): State<Arc<OAuthProxy>>, Form(form): Form<TokenForm>) -> Response {
    match redeem(&proxy, &form) {
        Ok(tokens) => {
            proxy.record("token", "success");
            (
                StatusCode::OK,
                [(header::CACHE_CONTROL, "no-store")],
                Json(tokens),
            )
                .into_response()
        }
        Err(refusal) => {
            proxy.record("token", refusal.label());
            oauth_error(StatusCode::BAD_REQUEST, "invalid_grant")
        }
    }
}

#[derive(Clone, Copy)]
enum Redemption {
    Refused,
    Expired,
    Replayed,
}

impl Redemption {
    fn label(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Expired => "expired",
            Self::Replayed => "replayed",
        }
    }
}

fn redeem(proxy: &OAuthProxy, form: &TokenForm) -> Result<Value, Redemption> {
    if form.grant_type.as_deref() != Some("authorization_code") {
        return Err(Redemption::Refused);
    }
    let code = form.code.as_deref().ok_or(Redemption::Refused)?;
    let now = proxy.clock.now();
    let mut codes = proxy.codes.lock().expect("codes lock");
    let issued = codes.get_mut(code).ok_or(Redemption::Refused)?;
    if now.saturating_duration_since(issued.created) >= CODE_TTL {
        codes.remove(code);
        return Err(Redemption::Expired);
    }
    if issued.used {
        return Err(Redemption::Replayed);
    }
    issued.used = true;
    let redirect_matches = form.redirect_uri.as_deref() == Some(issued.client_redirect.as_str());
    let pkce_matches = form
        .code_verifier
        .as_deref()
        .is_some_and(|verifier| s256(verifier) == issued.client_challenge);
    if !redirect_matches || !pkce_matches {
        return Err(Redemption::Refused);
    }
    Ok(issued.tokens.clone())
}

/// PKCE S256: base64url without padding of SHA-256 over the verifier.
pub fn s256(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

fn random_token() -> String {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).expect("OS random source is available");
    URL_SAFE_NO_PAD.encode(bytes)
}

fn is_unreserved(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~'))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

fn see_other(location: &str) -> Response {
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, location.to_owned()),
            (header::CACHE_CONTROL, "no-store".to_owned()),
        ],
    )
        .into_response()
}

fn oauth_error(status: StatusCode, code: &'static str) -> Response {
    (
        status,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"error": code})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::{body::Body, http::Request as HttpRequest};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;
    use crate::mcp::test_support::ManualClock;

    /// RFC 7636 appendix B verifier and its S256 challenge.
    const VERIFIER: &str = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    const CHALLENGE: &str = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
    const LOOPBACK: &str = "http://127.0.0.1:53682/cb";
    const CLAUDE: &str = "https://claude.ai/api/mcp/auth_callback";

    #[derive(Default)]
    struct MockExchange {
        fail: bool,
        calls: Mutex<Vec<(String, String, String)>>,
    }

    #[async_trait]
    impl TokenExchange for MockExchange {
        async fn exchange(
            &self,
            cognito: &CognitoClient,
            code: &str,
            redirect_uri: &str,
            verifier: &str,
        ) -> Result<Value, ExchangeError> {
            assert_eq!(cognito.client_id, "client-123");
            self.calls.lock().unwrap().push((
                code.to_owned(),
                redirect_uri.to_owned(),
                verifier.to_owned(),
            ));
            if self.fail {
                return Err(ExchangeError);
            }
            Ok(
                json!({"access_token": "cognito-access", "id_token": "cognito-id", "token_type": "Bearer"}),
            )
        }
    }

    struct Harness {
        clock: Arc<ManualClock>,
        exchange: Arc<MockExchange>,
        metrics: Arc<Metrics>,
        proxy: Arc<OAuthProxy>,
    }

    fn harness(cognito: bool, fail_exchange: bool) -> Harness {
        let clock = Arc::new(ManualClock::new());
        let exchange = Arc::new(MockExchange {
            fail: fail_exchange,
            ..MockExchange::default()
        });
        let metrics = Metrics::new("oauth-test").unwrap();
        let cognito = cognito.then(|| CognitoClient {
            domain: "auth.example.com".into(),
            client_id: "client-123".into(),
        });
        let proxy = Arc::new(OAuthProxy::with_key(
            clock.clone(),
            cognito,
            exchange.clone(),
            metrics.clone(),
            [7_u8; 32],
        ));
        Harness {
            clock,
            exchange,
            metrics,
            proxy,
        }
    }

    async fn send(
        proxy: &Arc<OAuthProxy>,
        request: HttpRequest<Body>,
    ) -> (StatusCode, HeaderMap, String) {
        let response = router(proxy.clone()).oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, headers, String::from_utf8_lossy(&body).into_owned())
    }

    fn get(path_and_query: &str) -> HttpRequest<Body> {
        HttpRequest::get(format!("https://colombo.gaulatti.com{path_and_query}"))
            .body(Body::empty())
            .unwrap()
    }

    fn form_post(path: &str, cookie: Option<&str>, pairs: &[(&str, &str)]) -> HttpRequest<Body> {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (key, value) in pairs {
            serializer.append_pair(key, value);
        }
        let mut builder = HttpRequest::post(format!("https://colombo.gaulatti.com{path}"))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        if let Some(cookie) = cookie {
            builder = builder.header(header::COOKIE, cookie);
        }
        builder.body(Body::from(serializer.finish())).unwrap()
    }

    fn authorize_path(redirect_uri: &str, state: &str) -> String {
        let mut url = Url::parse("https://colombo.gaulatti.com/oauth/authorize").unwrap();
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", "client-app")
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("state", state)
            .append_pair("code_challenge", CHALLENGE)
            .append_pair("code_challenge_method", "S256");
        format!("{}?{}", url.path(), url.query().unwrap())
    }

    fn location_query(headers: &HeaderMap) -> Vec<(String, String)> {
        let location = Url::parse(headers[header::LOCATION].to_str().unwrap()).unwrap();
        location
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect()
    }

    fn query_value(pairs: &[(String, String)], name: &str) -> String {
        pairs
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| panic!("missing {name}"))
    }

    /// Starts a loopback sign-in. Returns the pending identifier Cognito echoes
    /// back and the binding cookie pair the browser received.
    async fn start_loopback(harness: &Harness) -> (String, String) {
        let (status, headers, _) = send(
            &harness.proxy,
            get(&authorize_path(LOOPBACK, "client-state")),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        (
            query_value(&location_query(&headers), "state"),
            cookie_pair(&headers, BINDING_COOKIE),
        )
    }

    /// Cognito's redirect back to `/oauth/callback`, from a browser holding `cookie`.
    fn callback_get(code: &str, pending: &str, cookie: Option<&str>) -> HttpRequest<Body> {
        let mut builder = HttpRequest::get(format!(
            "https://colombo.gaulatti.com/oauth/callback?code={code}&state={pending}"
        ));
        if let Some(cookie) = cookie {
            builder = builder.header(header::COOKIE, cookie);
        }
        builder.body(Body::empty()).unwrap()
    }

    /// The full Set-Cookie header for `name`.
    fn set_cookie(headers: &HeaderMap, name: &str) -> String {
        headers
            .get_all(header::SET_COOKIE)
            .iter()
            .map(|value| value.to_str().unwrap().to_owned())
            .find(|value| value.starts_with(&format!("{name}=")))
            .unwrap_or_else(|| panic!("no {name} cookie set"))
    }

    /// The `name=value` pair a browser would send back.
    fn cookie_pair(headers: &HeaderMap, name: &str) -> String {
        set_cookie(headers, name)
            .split(';')
            .next()
            .unwrap()
            .to_owned()
    }

    /// The pending sign-in, nonce and MAC that a consent POST carries. The consent
    /// page no longer shows them, so tests read them from the store and the cookie.
    fn consent_fields(proxy: &OAuthProxy, headers: &HeaderMap) -> (String, String, String) {
        let binding_pair = cookie_pair(headers, BINDING_COOKIE);
        let binding = binding_pair.split_once('=').unwrap().1;
        let pending = proxy
            .pending
            .lock()
            .unwrap()
            .iter()
            .find(|(_, entry)| entry.binding == binding)
            .map(|(id, _)| id.clone())
            .expect("a pending sign-in for this browser");
        let nonce = consent_cookie(headers);
        let nonce = nonce.split_once('=').unwrap().1.to_owned();
        let mac = proxy.mac(&pending, &nonce);
        (pending, nonce, mac)
    }

    fn consent_cookie(headers: &HeaderMap) -> String {
        cookie_pair(headers, CONSENT_COOKIE)
    }

    #[test]
    fn redirect_classification_accepts_loopback_and_allowlisted_https_only() {
        for loopback in [
            "http://127.0.0.1:1/cb",
            "http://localhost/cb",
            "http://[::1]:9/cb",
        ] {
            let (kind, url) = parse_callback(loopback).unwrap();
            assert_eq!(kind, Callback::Loopback, "{loopback}");
            assert_eq!(url.as_str(), Url::parse(loopback).unwrap().as_str());
        }
        for (allowed, host) in [
            ("https://chatgpt.com/connector/oauth/x", "chatgpt.com"),
            ("https://claude.ai/api/mcp/auth_callback", "claude.ai"),
            ("https://claude.com/api/mcp/auth_callback", "claude.com"),
            ("https://www.cursor.com/cb", "www.cursor.com"),
        ] {
            assert_eq!(
                parse_callback(allowed).unwrap().0,
                Callback::AllowlistedHttps(host.to_owned()),
                "{allowed}"
            );
        }
        for refused in [
            "https://evil.example/cb",
            "http://claude.ai/cb",
            "https://cursor.com/cb",
            "http://evil.example.com/cb",
            "not a url",
        ] {
            assert!(parse_callback(refused).is_none(), "{refused}");
        }
    }

    #[test]
    fn s256_matches_the_rfc_7636_example_and_random_tokens_are_long_and_unique() {
        assert_eq!(s256(VERIFIER), CHALLENGE);
        let first = random_token();
        assert_eq!(first.len(), 43);
        assert_ne!(first, random_token());
        assert!(is_unreserved(&first));
        assert!(!is_unreserved("has space"));
    }

    #[test]
    fn cookie_lookup_finds_the_named_cookie_among_others() {
        let mut headers = HeaderMap::new();
        headers.append(
            header::COOKIE,
            "a=1; colombo_oauth_consent=abc; b=2".parse().unwrap(),
        );
        assert_eq!(cookie_value(&headers, CONSENT_COOKIE), Some("abc"));
        assert_eq!(cookie_value(&headers, "missing"), None);
        assert_eq!(cookie_value(&HeaderMap::new(), CONSENT_COOKIE), None);
    }

    #[test]
    fn html_escape_neutralises_markup() {
        assert_eq!(
            html_escape("<a href=\"x\">'&'</a>"),
            "&lt;a href=&quot;x&quot;&gt;&#x27;&amp;&#x27;&lt;/a&gt;"
        );
    }

    #[test]
    fn pinned_frame_is_rendered_byte_for_byte_with_only_the_four_slots_filled() {
        let rendered = pinned_page("consent", "Connect a.example to Colombo", "<p>Body</p>");
        let expected = PINNED_FRAME
            .replace("{{KIND}}", "consent")
            .replace("{{PRODUCT}}", "Colombo")
            .replace("{{TITLE}}", "Connect a.example to Colombo")
            .replace("{{BODY}}", "<p>Body</p>");
        assert_eq!(rendered, expected);
        assert!(!rendered.contains("{{"), "no slot is left unfilled");
        assert!(rendered.starts_with("<!doctype html>\n<html lang=\"en\">\n<head>\n"));
        assert!(rendered.ends_with("</main>\n</body>\n</html>"));
    }

    #[test]
    fn pinned_pages_have_no_script_and_no_external_reference() {
        for rendered in [
            pinned_page("connect", "Colombo MCP server", "<p>Body</p>"),
            pinned_page("refused", "Sign-in refused", "<p>Body</p>"),
        ] {
            let lower = rendered.to_ascii_lowercase();
            assert!(!lower.contains("<script"));
            assert!(!lower.contains("src="));
            assert!(!lower.contains("<link"));
            assert!(!lower.contains("@import"));
            assert!(!lower.contains("url("));
            assert!(
                !lower.contains("http"),
                "no external URL in the frame or body"
            );
            assert!(!lower.contains("href="));
        }
    }

    #[test]
    fn connect_page_escapes_endpoint_and_keeps_external_url_as_text() {
        let rendered = connect_page("https://example.test/<mcp>");
        assert!(rendered.contains("<code>https://example.test/&lt;mcp&gt;</code>"));
        assert!(!rendered.to_ascii_lowercase().contains("<script"));
        assert!(!rendered.contains("src="));
        assert!(!rendered.contains("<link"));
        assert!(!rendered.contains("href="));
    }

    #[tokio::test]
    async fn consent_page_escapes_request_host_and_has_no_form_or_action() {
        let response = consent_page("chat<evil.example");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let rendered = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(rendered.contains("chat&lt;evil.example"));
        assert!(!rendered.contains("chat<evil.example"));
        assert!(!rendered.to_ascii_lowercase().contains("<script"));
        assert!(!rendered.contains("<form"));
        assert!(!rendered.contains("href="));
    }

    #[test]
    fn the_hmac_key_comes_from_the_os_and_each_process_differs() {
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new());
        let exchange: Arc<dyn TokenExchange> = Arc::new(MockExchange::default());
        let metrics = Metrics::new("oauth-test").unwrap();
        let first =
            OAuthProxy::new(clock.clone(), None, exchange.clone(), metrics.clone()).unwrap();
        let second = OAuthProxy::new(clock, None, exchange, metrics).unwrap();
        assert_ne!(first.mac_key, second.mac_key);
        assert_ne!(first.mac_key, [0_u8; 32]);
        assert_eq!(first.mac("p", "n"), first.mac("p", "n"));
        assert_ne!(first.mac("p", "n"), second.mac("p", "n"));
    }

    /// HTTP send seam double: records each POST and replies without any socket.
    struct MockPoster {
        reply: Result<(u16, Vec<u8>), ()>,
        sent: Mutex<Vec<(String, String)>>,
    }

    impl MockPoster {
        fn replying(reply: Result<(u16, &str), ()>) -> Self {
            Self {
                reply: reply.map(|(status, body)| (status, body.as_bytes().to_vec())),
                sent: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl FormPost for MockPoster {
        async fn post_form(
            &self,
            url: &str,
            body: String,
        ) -> Result<(u16, Vec<u8>), ExchangeError> {
            self.sent.lock().unwrap().push((url.to_owned(), body));
            self.reply.clone().map_err(|()| ExchangeError)
        }
    }

    fn cognito_client() -> CognitoClient {
        CognitoClient {
            domain: "auth.example.com".into(),
            client_id: "client-123".into(),
        }
    }

    #[tokio::test]
    async fn cognito_exchange_posts_the_pkce_form_to_the_token_url() {
        let http = CognitoHttp::with_poster(MockPoster::replying(Ok((
            200,
            r#"{"access_token":"a","id_token":"i","token_type":"Bearer"}"#,
        ))));
        let tokens = http
            .exchange(&cognito_client(), "the code", CALLBACK_URI, VERIFIER)
            .await
            .unwrap();
        assert_eq!(tokens["access_token"], "a");
        let sent = http.poster.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "https://auth.example.com/oauth2/token");
        let form: Vec<(String, String)> = url::form_urlencoded::parse(sent[0].1.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(
            form,
            [
                ("grant_type", "authorization_code"),
                ("client_id", "client-123"),
                ("code", "the code"),
                ("redirect_uri", CALLBACK_URI),
                ("code_verifier", VERIFIER),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
        );
    }

    #[tokio::test]
    async fn cognito_exchange_fails_on_transport_error_status_or_malformed_reply() {
        for reply in [
            Err(()),
            Ok((400, r#"{"error":"invalid_grant"}"#)),
            Ok((302, "")),
            Ok((500, r#"{"access_token":"a"}"#)),
            Ok((200, "not json")),
            Ok((200, r#"["not","an","object"]"#)),
        ] {
            let http = CognitoHttp::with_poster(MockPoster::replying(reply));
            assert!(
                http.exchange(&cognito_client(), "c", CALLBACK_URI, VERIFIER)
                    .await
                    .is_err(),
                "{reply:?}"
            );
            assert_eq!(http.poster.sent.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn discovery_routes_describe_the_service_origin() {
        let harness = harness(true, false);
        let (status, _, body) = send(
            &harness.proxy,
            get("/.well-known/oauth-authorization-server"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["issuer"], PUBLIC_ORIGIN);
        assert_eq!(
            value["authorization_endpoint"],
            "https://colombo.gaulatti.com/oauth/authorize"
        );
        assert_eq!(
            value["token_endpoint"],
            "https://colombo.gaulatti.com/oauth/token"
        );
        assert_eq!(
            value["registration_endpoint"],
            "https://colombo.gaulatti.com/register"
        );
        assert_eq!(value["code_challenge_methods_supported"], json!(["S256"]));

        for path in [
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/mcp",
        ] {
            let (status, _, body) = send(&harness.proxy, get(path)).await;
            assert_eq!(status, StatusCode::OK);
            let value: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(value["resource"], "https://colombo.gaulatti.com/mcp");
            assert_eq!(value["authorization_servers"], json!([PUBLIC_ORIGIN]));
        }
        let discovery = harness.metrics.encode().unwrap();
        assert!(
            String::from_utf8(discovery)
                .unwrap()
                .contains("colombo_mcp_oauth_total{result=\"success\",step=\"discovery\"} 3")
        );
    }

    #[tokio::test]
    async fn register_is_stateless_and_refuses_unlisted_callbacks() {
        let harness = harness(true, false);
        let request = |uris: Value| {
            HttpRequest::post("https://colombo.gaulatti.com/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({"redirect_uris": uris}).to_string()))
                .unwrap()
        };
        let (status, _, body) = send(&harness.proxy, request(json!([LOOPBACK, CLAUDE]))).await;
        assert_eq!(status, StatusCode::CREATED);
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["token_endpoint_auth_method"], "none");
        assert_eq!(value["redirect_uris"], json!([LOOPBACK, CLAUDE]));
        assert!(value["client_id"].as_str().unwrap().len() >= 43);

        let (status, _, _) =
            send(&harness.proxy, request(json!(["https://evil.example/cb"]))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _, _) = send(&harness.proxy, request(json!([]))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let too_many: Vec<String> = (0..=MAX_REDIRECT_URIS)
            .map(|i| format!("http://127.0.0.1:{}/cb", 1000 + i))
            .collect();
        let (status, _, _) = send(&harness.proxy, request(json!(too_many))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn loopback_redirect_on_any_port_goes_to_cognito_with_the_service_callback() {
        let harness = harness(true, false);
        for redirect in [
            "http://127.0.0.1:53682/cb",
            "http://localhost:4000/x",
            "http://[::1]:7/cb",
        ] {
            let (status, headers, _) =
                send(&harness.proxy, get(&authorize_path(redirect, "s"))).await;
            assert_eq!(status, StatusCode::SEE_OTHER, "{redirect}");
            let location = headers[header::LOCATION].to_str().unwrap();
            assert!(
                location.starts_with("https://auth.example.com/oauth2/authorize?"),
                "{location}"
            );
            let pairs = location_query(&headers);
            assert_eq!(query_value(&pairs, "redirect_uri"), CALLBACK_URI);
            assert_eq!(query_value(&pairs, "client_id"), "client-123");
            assert_eq!(query_value(&pairs, "code_challenge_method"), "S256");
            assert_eq!(query_value(&pairs, "response_type"), "code");
            assert_ne!(
                query_value(&pairs, "code_challenge"),
                CHALLENGE,
                "the proxy uses its own PKCE toward Cognito"
            );
        }
    }

    #[tokio::test]
    async fn cognito_challenge_is_the_s256_of_the_verifier_the_proxy_later_sends() {
        let harness = harness(true, false);
        let (_, headers, _) = send(&harness.proxy, get(&authorize_path(LOOPBACK, "s"))).await;
        let challenge = query_value(&location_query(&headers), "code_challenge");
        let pending_id = query_value(&location_query(&headers), "state");
        let binding = cookie_pair(&headers, BINDING_COOKIE);
        let (status, _, _) = send(
            &harness.proxy,
            callback_get("cognito-code", &pending_id, Some(&binding)),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let sent_verifier = harness.exchange.calls.lock().unwrap()[0].2.clone();
        assert_eq!(s256(&sent_verifier), challenge);
    }

    #[tokio::test]
    async fn allowlisted_https_callback_shows_consent_with_nonce_cookie_and_no_action() {
        let harness = harness(true, false);
        let (status, headers, body) = send(&harness.proxy, get(&authorize_path(CLAUDE, "s"))).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            headers[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        let set_cookie = set_cookie(&headers, CONSENT_COOKIE);
        for attribute in ["HttpOnly", "Secure", "SameSite=Strict", "Path=/oauth"] {
            assert!(
                set_cookie.contains(attribute),
                "{attribute} missing from {set_cookie}"
            );
        }
        assert!(body.contains("<main data-kind=\"consent\">"));
        assert!(body.contains("Connect claude.ai to Colombo"));
        // The pinned frame has no form, and a link to the POST would be a GET, so
        // the page offers no continue action at all.
        assert!(!body.contains("<form"));
        assert!(!body.contains("class=\"action\""));
        assert!(!body.contains("href="));
        let nonce = consent_cookie(&headers);
        let nonce = nonce.split_once('=').unwrap().1;
        // A GET must not confirm consent: the old continue route is gone.
        let (status, continue_headers, _) = send(
            &harness.proxy,
            get(&format!(
                "/oauth/consent/continue?pending=p&nonce={nonce}&mac=m"
            )),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(continue_headers.get(header::LOCATION).is_none());
        assert!(harness.exchange.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn unlisted_callbacks_and_bad_authorize_requests_are_400() {
        let harness = harness(true, false);
        for redirect in ["https://evil.example/cb", "http://claude.ai/cb"] {
            let (status, _, _) = send(&harness.proxy, get(&authorize_path(redirect, "s"))).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{redirect}");
        }
        let plain_challenge = authorize_path(LOOPBACK, "s").replace("S256", "plain");
        let (status, _, _) = send(&harness.proxy, get(&plain_challenge)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "plain PKCE is refused");
        let no_code =
            authorize_path(LOOPBACK, "s").replace("response_type=code", "response_type=token");
        let (status, _, _) = send(&harness.proxy, get(&no_code)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "implicit flow is refused");
        let (status, _, _) = send(&harness.proxy, get("/oauth/authorize?response_type=code")).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "missing parameters are refused"
        );
    }

    #[tokio::test]
    async fn without_cognito_configured_sign_in_is_503_but_discovery_still_works() {
        let harness = harness(false, false);
        let (status, _, _) = send(&harness.proxy, get(&authorize_path(LOOPBACK, "s"))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _, _) = send(
            &harness.proxy,
            get("/.well-known/oauth-authorization-server"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn consent_needs_a_matching_binding_cookie_and_a_valid_mac() {
        let harness = harness(true, false);
        let (_, headers, _) = send(&harness.proxy, get(&authorize_path(CLAUDE, "s"))).await;
        let (pending, nonce, mac) = consent_fields(&harness.proxy, &headers);
        let cookie = consent_cookie(&headers);

        let mismatched = format!("colombo_oauth_consent={}", "0".repeat(43));
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some(&mismatched),
                &[("pending", &pending), ("nonce", &nonce), ("mac", &mac)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "binding cookie mismatch");

        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                None,
                &[("pending", &pending), ("nonce", &nonce), ("mac", &mac)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "missing cookie");

        let forged = "0".repeat(64);
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some(&cookie),
                &[("pending", &pending), ("nonce", &nonce), ("mac", &forged)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "forged mac");

        let (status, headers, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some(&cookie),
                &[("pending", &pending), ("nonce", &nonce), ("mac", &mac)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        assert!(
            headers[header::LOCATION]
                .to_str()
                .unwrap()
                .starts_with("https://auth.example.com/oauth2/authorize?")
        );
    }

    #[tokio::test]
    async fn consent_for_an_expired_sign_in_is_refused() {
        let harness = harness(true, false);
        let (_, headers, _) = send(&harness.proxy, get(&authorize_path(CLAUDE, "s"))).await;
        let (pending, nonce, mac) = consent_fields(&harness.proxy, &headers);
        harness.clock.advance(PENDING_TTL);
        let cookie = consent_cookie(&headers);
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some(&cookie),
                &[("pending", &pending), ("nonce", &nonce), ("mac", &mac)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn every_sign_in_start_sets_a_lax_binding_cookie() {
        let harness = harness(true, false);
        for redirect in [LOOPBACK, CLAUDE] {
            let (_, headers, _) = send(&harness.proxy, get(&authorize_path(redirect, "s"))).await;
            let binding = set_cookie(&headers, BINDING_COOKIE);
            for attribute in [
                "HttpOnly",
                "Secure",
                "SameSite=Lax",
                "Path=/oauth",
                "Max-Age=600",
            ] {
                assert!(
                    binding.contains(attribute),
                    "{attribute} missing: {binding}"
                );
            }
            assert_eq!(cookie_pair(&headers, BINDING_COOKIE).len(), 22 + 43);
        }
    }

    #[tokio::test]
    async fn callback_without_the_starting_browsers_binding_cookie_is_400() {
        let harness = harness(true, false);
        let (pending, binding) = start_loopback(&harness).await;
        let (status, _, _) = send(&harness.proxy, callback_get("c", &pending, None)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "missing binding cookie");
        let (status, _, _) =
            send(&harness.proxy, callback_get("c", &pending, Some(&binding))).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "a refused callback consumed the pending sign-in"
        );

        let (pending, _) = start_loopback(&harness).await;
        let (_, other_binding) = start_loopback(&harness).await;
        for cookie in [
            other_binding.as_str(),
            "colombo_oauth_binding=",
            "colombo_oauth_consent=x",
        ] {
            let (pending_again, _) = start_loopback(&harness).await;
            let (status, _, _) = send(
                &harness.proxy,
                callback_get("c", &pending_again, Some(cookie)),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "mismatch: {cookie}");
        }
        let (status, _, _) = send(
            &harness.proxy,
            callback_get("c", &pending, Some(&other_binding)),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "another sign-in's cookie does not bind"
        );
        assert!(
            harness.exchange.calls.lock().unwrap().is_empty(),
            "Cognito is never called for an unbound callback"
        );
        assert!(harness.proxy.codes.lock().unwrap().is_empty());
        let metrics = String::from_utf8(harness.metrics.encode().unwrap()).unwrap();
        assert!(
            metrics.contains("colombo_mcp_oauth_total{result=\"refused\",step=\"callback\"} 6")
        );
    }

    #[tokio::test]
    async fn a_consented_cognito_url_sent_to_another_browser_cannot_finish_sign_in() {
        let harness = harness(true, false);
        // The attacker starts a claude.ai sign-in and clicks Allow in their own browser.
        let (_, headers, _) = send(&harness.proxy, get(&authorize_path(CLAUDE, "s"))).await;
        let attacker_cookies = format!(
            "{}; {}",
            consent_cookie(&headers),
            cookie_pair(&headers, BINDING_COOKIE)
        );
        let (pending, nonce, mac) = consent_fields(&harness.proxy, &headers);
        let (status, headers, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some(&attacker_cookies),
                &[("pending", &pending), ("nonce", &nonce), ("mac", &mac)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        assert_eq!(query_value(&location_query(&headers), "state"), pending);
        // The victim follows that Cognito URL; Cognito returns them to the callback.
        let (_, victim_binding) = start_loopback(&harness).await;
        for victim in [None, Some(victim_binding.as_str())] {
            let (status, _, _) = send(
                &harness.proxy,
                callback_get("victim-code", &pending, victim),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{victim:?}");
        }
        assert!(harness.exchange.calls.lock().unwrap().is_empty());
        assert!(harness.proxy.codes.lock().unwrap().is_empty());

        // The browser that started and consented completes its own sign-in.
        let (_, headers, _) = send(&harness.proxy, get(&authorize_path(CLAUDE, "s"))).await;
        let cookies = format!(
            "{}; {}",
            consent_cookie(&headers),
            cookie_pair(&headers, BINDING_COOKIE)
        );
        let (pending, nonce, mac) = consent_fields(&harness.proxy, &headers);
        send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some(&cookies),
                &[("pending", &pending), ("nonce", &nonce), ("mac", &mac)],
            ),
        )
        .await;
        let (status, headers, _) = send(
            &harness.proxy,
            callback_get("own-code", &pending, Some(&cookies)),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        assert!(
            headers[header::LOCATION]
                .to_str()
                .unwrap()
                .starts_with(&format!("{CLAUDE}?code="))
        );
    }

    #[tokio::test]
    async fn without_cognito_configured_consent_and_callback_are_503() {
        let harness = harness(false, false);
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/consent",
                Some("colombo_oauth_consent=n"),
                &[("pending", "p"), ("nonce", "n"), ("mac", "m")],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _, _) = send(
            &harness.proxy,
            callback_get("c", "p", Some("colombo_oauth_binding=b")),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(harness.exchange.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn callback_exchanges_the_code_and_returns_a_single_use_client_code() {
        let harness = harness(true, false);
        let (pending, binding) = start_loopback(&harness).await;
        let (status, headers, _) = send(
            &harness.proxy,
            callback_get("cognito-code", &pending, Some(&binding)),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        assert!(
            set_cookie(&headers, BINDING_COOKIE).contains("Max-Age=0"),
            "the binding cookie is cleared once used"
        );
        let target = Url::parse(headers[header::LOCATION].to_str().unwrap()).unwrap();
        assert_eq!(target.as_str().split('?').next().unwrap(), LOOPBACK);
        let pairs = location_query(&headers);
        assert_eq!(query_value(&pairs, "state"), "client-state");
        let client_code = query_value(&pairs, "code");
        {
            let calls = harness.exchange.calls.lock().unwrap();
            assert_eq!(calls[0].0, "cognito-code");
            assert_eq!(calls[0].1, CALLBACK_URI);
        }

        let (status, _, body) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[
                    ("grant_type", "authorization_code"),
                    ("code", &client_code),
                    ("redirect_uri", LOOPBACK),
                    ("code_verifier", VERIFIER),
                ],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let tokens: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(tokens["access_token"], "cognito-access");
        let (status, _, body) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[
                    ("grant_type", "authorization_code"),
                    ("code", &client_code),
                    ("redirect_uri", LOOPBACK),
                    ("code_verifier", VERIFIER),
                ],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "replay is refused: {body}");
        let metrics = String::from_utf8(harness.metrics.encode().unwrap()).unwrap();
        assert!(metrics.contains("colombo_mcp_oauth_total{result=\"replayed\",step=\"token\"} 1"));
        assert!(metrics.contains("colombo_mcp_oauth_total{result=\"success\",step=\"token\"} 1"));
    }

    #[tokio::test]
    async fn callbacks_that_do_not_match_a_live_sign_in_are_refused() {
        let harness = harness(true, false);
        for query in [
            "/oauth/callback?code=c&state=unknown",
            "/oauth/callback?error=access_denied",
            "/oauth/callback?state=x",
        ] {
            let (status, _, _) = send(&harness.proxy, get(query)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        }
        let (pending, binding) = start_loopback(&harness).await;
        harness.clock.advance(PENDING_TTL);
        let (status, _, _) =
            send(&harness.proxy, callback_get("c", &pending, Some(&binding))).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "an expired sign-in is refused"
        );
        assert!(
            harness.exchange.calls.lock().unwrap().is_empty(),
            "Cognito is never called for these"
        );
        let metrics = String::from_utf8(harness.metrics.encode().unwrap()).unwrap();
        assert!(
            metrics.contains("colombo_mcp_oauth_total{result=\"expired\",step=\"callback\"} 1")
        );
    }

    #[tokio::test]
    async fn a_failed_cognito_exchange_is_502_and_issues_nothing() {
        let harness = harness(true, true);
        let (pending, binding) = start_loopback(&harness).await;
        let (status, _, _) =
            send(&harness.proxy, callback_get("c", &pending, Some(&binding))).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(harness.proxy.codes.lock().unwrap().is_empty());
    }

    async fn issued_code(harness: &Harness, redirect: &str) -> String {
        let (_, headers, _) = send(&harness.proxy, get(&authorize_path(redirect, "s"))).await;
        let pending = query_value(&location_query(&headers), "state");
        let binding = cookie_pair(&headers, BINDING_COOKIE);
        let (_, headers, _) =
            send(&harness.proxy, callback_get("c", &pending, Some(&binding))).await;
        query_value(&location_query(&headers), "code")
    }

    #[tokio::test]
    async fn token_redemption_refuses_pkce_mismatch_wrong_redirect_grant_and_expiry() {
        let harness = harness(true, false);
        let code = issued_code(&harness, LOOPBACK).await;
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[
                    ("grant_type", "authorization_code"),
                    ("code", &code),
                    ("redirect_uri", LOOPBACK),
                    (
                        "code_verifier",
                        "wrong-verifier-value-that-is-long-enough-43",
                    ),
                ],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "PKCE mismatch");

        let code = issued_code(&harness, LOOPBACK).await;
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[
                    ("grant_type", "authorization_code"),
                    ("code", &code),
                    ("redirect_uri", "http://127.0.0.1:1/other"),
                    ("code_verifier", VERIFIER),
                ],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "redirect mismatch");

        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[("grant_type", "password"), ("code", &code)],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "wrong grant");

        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[
                    ("grant_type", "authorization_code"),
                    ("code", "never-issued"),
                    ("redirect_uri", LOOPBACK),
                    ("code_verifier", VERIFIER),
                ],
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "unknown code");

        let expiring = issued_code(&harness, LOOPBACK).await;
        harness.clock.advance(CODE_TTL);
        let (status, _, _) = send(
            &harness.proxy,
            form_post(
                "/oauth/token",
                None,
                &[
                    ("grant_type", "authorization_code"),
                    ("code", &expiring),
                    ("redirect_uri", LOOPBACK),
                    ("code_verifier", VERIFIER),
                ],
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "a code older than 60 s is refused"
        );

        let metrics = String::from_utf8(harness.metrics.encode().unwrap()).unwrap();
        assert!(metrics.contains("colombo_mcp_oauth_total{result=\"expired\",step=\"token\"} 1"));
        assert!(metrics.contains("colombo_mcp_oauth_total{result=\"refused\",step=\"token\"} 4"));
    }

    #[tokio::test]
    async fn stores_refuse_new_entries_with_503_at_the_cap() {
        let harness = harness(true, false);
        let far = harness.clock.now();
        {
            let mut pending = harness.proxy.pending.lock().unwrap();
            for index in 0..STORE_CAP {
                pending.insert(
                    format!("filler-{index}"),
                    Pending {
                        client_redirect: LOOPBACK.into(),
                        client_target: Url::parse(LOOPBACK).unwrap(),
                        binding: "filler".into(),
                        client_state: None,
                        client_challenge: CHALLENGE.into(),
                        cognito_verifier: VERIFIER.into(),
                        created: far,
                    },
                );
            }
        }
        let (status, _, _) = send(&harness.proxy, get(&authorize_path(LOOPBACK, "s"))).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "pending store is full"
        );

        harness.clock.advance(PENDING_TTL);
        let (status, _, _) = send(&harness.proxy, get(&authorize_path(LOOPBACK, "s"))).await;
        assert_eq!(
            status,
            StatusCode::SEE_OTHER,
            "expired entries free the store"
        );

        {
            let mut codes = harness.proxy.codes.lock().unwrap();
            for index in 0..STORE_CAP {
                codes.insert(
                    format!("code-{index}"),
                    Issued {
                        client_redirect: LOOPBACK.into(),
                        client_challenge: CHALLENGE.into(),
                        tokens: json!({}),
                        created: harness.clock.now(),
                        used: false,
                    },
                );
            }
        }
        let (pending, binding) = start_loopback(&harness).await;
        let (status, _, _) =
            send(&harness.proxy, callback_get("c", &pending, Some(&binding))).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "code store is full"
        );
    }
}
