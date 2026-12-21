//! Pompeii authorization for MCP bearer credentials.
//!
//! The gate asks an [`Authorizer`] whether a credential may use one key.
//! [`PompeiiAuthorizer`] reaches Pompeii through an [`AuthorizeTransport`]
//! seam. Any transport error or timeout is `Undecided`, which the gate turns
//! into 503 with no grant. [`GrpcTransport`] is the real wire call.

use std::time::Duration;

use async_trait::async_trait;
use tonic::client::Grpc;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic_prost::ProstCodec;

use crate::config::PompeiiTarget;

/// Upper bound on one Authorize call before the outcome is `Undecided`.
pub const AUTHORIZE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Allow,
    Deny,
    /// Pompeii does not accept the credential: the caller must sign in again.
    Unauthenticated,
    Undecided,
}

#[async_trait]
pub trait Authorizer: Send + Sync {
    /// Decides whether `credential` may use `key`. Never logs the credential.
    async fn authorize(&self, credential: &str, key: &str) -> Verdict;
}

#[derive(Debug, thiserror::Error)]
#[error("authorize transport unavailable")]
pub struct TransportError;

/// Wire call to Pompeii's Authorize method. Tests substitute a mock.
#[async_trait]
pub trait AuthorizeTransport: Send + Sync {
    async fn call(
        &self,
        endpoint: &str,
        credential: &str,
        key: &str,
    ) -> Result<Verdict, TransportError>;
}

pub struct PompeiiAuthorizer<T> {
    endpoint: &'static str,
    transport: T,
    timeout: Duration,
}

impl<T: AuthorizeTransport> PompeiiAuthorizer<T> {
    pub fn new(target: PompeiiTarget, transport: T) -> Self {
        Self {
            endpoint: target.endpoint(),
            transport,
            timeout: AUTHORIZE_TIMEOUT,
        }
    }

    pub fn endpoint(&self) -> &'static str {
        self.endpoint
    }
}

#[async_trait]
impl<T: AuthorizeTransport> Authorizer for PompeiiAuthorizer<T> {
    async fn authorize(&self, credential: &str, key: &str) -> Verdict {
        match tokio::time::timeout(
            self.timeout,
            self.transport.call(self.endpoint, credential, key),
        )
        .await
        {
            Ok(Ok(verdict)) => verdict,
            Ok(Err(_)) | Err(_) => Verdict::Undecided,
        }
    }
}

/// The part of Pompeii's `pompeii.authorization.v1` contract used here.
#[derive(Clone, PartialEq, prost::Message)]
struct AuthorizeRequest {
    #[prost(string, tag = "1")]
    bearer_token: String,
    #[prost(string, tag = "2")]
    permission: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct AuthorizeResponse {
    #[prost(bool, tag = "1")]
    authenticated: bool,
    #[prost(bool, tag = "2")]
    allowed: bool,
}

const AUTHORIZE_PATH: &str = "/pompeii.authorization.v1.AuthorizationService/Authorize";

/// Calls Pompeii over gRPC. The connection opens on first use, is shared and
/// reconnects by itself.
#[derive(Default)]
pub struct GrpcTransport {
    channel: tokio::sync::OnceCell<Channel>,
}

#[async_trait]
impl AuthorizeTransport for GrpcTransport {
    async fn call(
        &self,
        endpoint: &str,
        credential: &str,
        key: &str,
    ) -> Result<Verdict, TransportError> {
        let channel = self
            .channel
            .get_or_try_init(|| async { connect(endpoint) })
            .await?;
        let mut client = Grpc::new(channel.clone());
        client.ready().await.map_err(|_| TransportError)?;
        let answer: AuthorizeResponse = client
            .unary(
                tonic::Request::new(AuthorizeRequest {
                    bearer_token: credential.to_owned(),
                    permission: key.to_owned(),
                }),
                PathAndQuery::from_static(AUTHORIZE_PATH),
                ProstCodec::default(),
            )
            .await
            .map_err(|_| TransportError)?
            .into_inner();
        Ok(match (answer.authenticated, answer.allowed) {
            (true, true) => Verdict::Allow,
            (true, false) => Verdict::Deny,
            (false, _) => Verdict::Unauthenticated,
        })
    }
}

fn connect(endpoint: &str) -> Result<Channel, TransportError> {
    let mut target = Endpoint::from_shared(endpoint.to_owned())
        .map_err(|_| TransportError)?
        .connect_timeout(AUTHORIZE_TIMEOUT);
    if endpoint.starts_with("https://") {
        target = target
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .map_err(|_| TransportError)?;
    }
    Ok(target.connect_lazy())
}

pub fn production(target: PompeiiTarget) -> PompeiiAuthorizer<GrpcTransport> {
    PompeiiAuthorizer::new(target, GrpcTransport::default())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    struct MockTransport {
        reply: Result<Verdict, ()>,
        seen: Mutex<Vec<(String, String, String)>>,
    }

    #[async_trait]
    impl AuthorizeTransport for MockTransport {
        async fn call(
            &self,
            endpoint: &str,
            credential: &str,
            key: &str,
        ) -> Result<Verdict, TransportError> {
            self.seen.lock().unwrap().push((
                endpoint.to_owned(),
                credential.to_owned(),
                key.to_owned(),
            ));
            self.reply.map_err(|()| TransportError)
        }
    }

    fn mock(reply: Result<Verdict, ()>) -> MockTransport {
        MockTransport {
            reply,
            seen: Mutex::new(Vec::new()),
        }
    }

    #[tokio::test]
    async fn mapped_transport_verdicts_pass_through() {
        for (reply, expected) in [
            (Ok(Verdict::Allow), Verdict::Allow),
            (Ok(Verdict::Deny), Verdict::Deny),
            (Ok(Verdict::Undecided), Verdict::Undecided),
            (Err(()), Verdict::Undecided),
        ] {
            let authorizer = PompeiiAuthorizer::new(PompeiiTarget::Local, mock(reply));
            assert_eq!(
                authorizer
                    .authorize("credential-value", "colombo:uploads:read")
                    .await,
                expected
            );
        }
    }

    #[tokio::test]
    async fn credential_is_handed_to_authorize_with_the_named_key() {
        let authorizer =
            PompeiiAuthorizer::new(PompeiiTarget::Production, mock(Ok(Verdict::Allow)));
        authorizer.authorize("a.b.c", "colombo:uploads:read").await;
        let seen = authorizer.transport.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "https://api.pompeii.gaulatti.com:443");
        assert_eq!(seen[0].1, "a.b.c");
        assert_eq!(seen[0].2, "colombo:uploads:read");
    }

    struct NeverReturns;

    #[async_trait]
    impl AuthorizeTransport for NeverReturns {
        async fn call(&self, _: &str, _: &str, _: &str) -> Result<Verdict, TransportError> {
            std::future::pending().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_is_undecided() {
        let authorizer = PompeiiAuthorizer::new(PompeiiTarget::Local, NeverReturns);
        assert_eq!(
            authorizer.authorize("a.b.c", "colombo:uploads:read").await,
            Verdict::Undecided
        );
        assert_eq!(authorizer.endpoint(), "http://host.docker.internal:50087");
    }

    /// Serves one gRPC answer on a real socket and keeps the request it got.
    async fn pompeii(answer: &'static [u8]) -> (String, Arc<Mutex<Option<AuthorizeRequest>>>) {
        use axum::body::{Body, Bytes};
        use axum::http::{HeaderMap, HeaderValue, Response};
        use http_body_util::{BodyExt, Full};
        use prost::Message;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(None));
        let keep = seen.clone();
        let app = axum::Router::new().route(
            AUTHORIZE_PATH,
            axum::routing::post(move |body: Bytes| async move {
                // A gRPC frame: one flag byte and a four-byte length.
                *keep.lock().unwrap() = Some(AuthorizeRequest::decode(&body[5..]).unwrap());
                let mut frame = vec![0, 0, 0, 0, answer.len() as u8];
                frame.extend(answer);
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                Response::builder()
                    .header("content-type", "application/grpc")
                    .body(Body::new(
                        Full::new(Bytes::from(frame))
                            .with_trailers(async move { Some(Ok(trailers)) }),
                    ))
                    .unwrap()
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, seen)
    }

    #[tokio::test]
    async fn grpc_transport_asks_pompeii_and_maps_its_answer() {
        let cases: [(&'static [u8], Verdict); 4] = [
            (&[0x08, 1, 0x10, 1], Verdict::Allow),
            (&[0x08, 1], Verdict::Deny),
            (&[0x10, 1], Verdict::Unauthenticated),
            (&[], Verdict::Unauthenticated),
        ];
        for (answer, expected) in cases {
            let (endpoint, seen) = pompeii(answer).await;
            let verdict = GrpcTransport::default()
                .call(&endpoint, "a.b.c", "colombo:uploads:read")
                .await
                .unwrap();
            assert_eq!(verdict, expected);
            let seen = seen.lock().unwrap().take().unwrap();
            assert_eq!(seen.bearer_token, "a.b.c");
            assert_eq!(seen.permission, "colombo:uploads:read");
        }
    }

    #[tokio::test]
    async fn unreachable_pompeii_grants_nothing() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        assert!(
            GrpcTransport::default()
                .call(&endpoint, "a.b.c", "colombo:uploads:read")
                .await
                .is_err()
        );
    }

    /// Asks the real Pompeii with a worthless token. Run by hand:
    /// `cargo test --lib real_pompeii -- --ignored`.
    #[tokio::test]
    #[ignore = "needs the network"]
    async fn real_pompeii_refuses_a_worthless_token() {
        assert_eq!(
            production(PompeiiTarget::Production)
                .authorize("a.b.c", "colombo:uploads:read")
                .await,
            Verdict::Unauthenticated
        );
    }
}
