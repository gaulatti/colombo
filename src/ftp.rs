use std::{
    fmt::{Debug, Display},
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use dashmap::DashMap;
use libunftp::{ServerBuilder, options::PassiveHost};
use sqlx::PgPool;
use tempfile::TempDir;
use unftp_core::{
    auth::{
        AuthenticationError, Authenticator, Credentials, Principal, UserDetail, UserDetailError,
        UserDetailProvider,
    },
    storage::{
        Error as StorageError, ErrorKind, Fileinfo, Metadata, Result as StorageResult,
        StorageBackend,
    },
};
use unftp_sbe_fs::{Filesystem, Meta};
use uuid::Uuid;

use crate::{
    cms::{CmsClient, ValidationError},
    config::Config,
    db,
    domain::SessionData,
    metrics::Metrics,
    upload::{SessionHandle, UploadService},
};

#[derive(Clone)]
pub struct ColomboUser {
    username: String,
    lease: Arc<SessionLease>,
}

impl Display for ColomboUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.username)
    }
}
impl Debug for ColomboUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColomboUser")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}
impl UserDetail for ColomboUser {}

/// Lives as long as the FTP session and any transfer it still has open.
struct SessionLease {
    session: Arc<SessionHandle>,
    /// Private to this session, so equal camera filenames never share a file.
    /// Dropping it removes the directory and any unaccepted partial transfer.
    ingress: TempDir,
    metrics: Arc<Metrics>,
}
impl Drop for SessionLease {
    fn drop(&mut self) {
        self.metrics.ftp_sessions.dec();
        self.metrics
            .ftp_connection_events
            .with_label_values(&["disconnect"])
            .inc();
    }
}

struct FtpAuth {
    pool: PgPool,
    cms: CmsClient,
    master_password: Option<String>,
    pending: Arc<DashMap<String, ColomboUser>>,
    metrics: Arc<Metrics>,
    ftp_root: PathBuf,
}

/// Creates an empty, uniquely named directory readable only by this service.
fn session_ingress(ftp_root: &Path) -> std::io::Result<TempDir> {
    tempfile::Builder::new()
        .prefix("session-")
        .tempdir_in(ftp_root)
}

fn record_tenant_lookup_failure(metrics: &Metrics, tenant_id: &str) {
    metrics.record_authentication_unavailable("ftp", tenant_id, "tenant_lookup", "database");
}

fn record_ingress_failure(metrics: &Metrics, tenant_id: &str) {
    metrics.record_authentication_unavailable("ftp", tenant_id, "ingress", "io");
}

impl Debug for FtpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FtpAuth").finish_non_exhaustive()
    }
}

/// Authentication flow with dependency boundaries shared by production and unit tests.
async fn authenticate_with<I, L, V, F>(
    metrics: &Metrics,
    master_password: Option<&str>,
    username: &str,
    password: Option<&str>,
    lookup: L,
    validate: V,
    ingress: impl FnOnce() -> std::io::Result<I>,
) -> Result<(SessionData, I), AuthenticationError>
where
    L: std::future::Future<Output = Result<Option<crate::domain::Tenant>, sqlx::Error>>,
    V: FnOnce(crate::domain::Tenant, String) -> F,
    F: std::future::Future<Output = Result<SessionData, ValidationError>>,
{
    let password = match password {
        Some(password) => password,
        None => {
            metrics
                .authentication_attempts
                .with_label_values(&["ftp", "unsupported"])
                .inc();
            return Err(AuthenticationError::BadPassword);
        }
    };
    let tenant = match lookup.await {
        Ok(Some(tenant)) => tenant,
        Ok(None) => {
            tracing::info!("FTP authentication unknown user");
            metrics
                .authentication_attempts
                .with_label_values(&["ftp", "unknown_user"])
                .inc();
            return Err(AuthenticationError::BadUser);
        }
        Err(_) => {
            record_tenant_lookup_failure(metrics, "unknown");
            metrics
                .authentication_attempts
                .with_label_values(&["ftp", "unavailable"])
                .inc();
            return Err(AuthenticationError::new("tenant lookup failed"));
        }
    };
    let tenant_id = tenant.id;
    let session = if master_password.is_some_and(|master| master == password) {
        metrics
            .authentication_attempts
            .with_label_values(&["ftp", "support_bypass"])
            .inc();
        tracing::info!("master-password FTP support bypass used");
        SessionData {
            tenant: tenant.clone(),
            assignment_id: format!("support-assignment-{username}"),
            upload: None,
            validation_key: None,
        }
    } else {
        match validate(tenant.clone(), password.to_owned()).await {
            Ok(value) => value,
            Err(ValidationError::Denied) => {
                tracing::info!(tenant_id, "FTP authentication denied");
                metrics
                    .authentication_attempts
                    .with_label_values(&["ftp", "denied"])
                    .inc();
                return Err(AuthenticationError::BadPassword);
            }
            Err(error @ ValidationError::Unavailable(_)) => {
                crate::cms::record_authentication_unavailable(
                    metrics,
                    "ftp",
                    &tenant_id.to_string(),
                    &error,
                );
                metrics
                    .authentication_attempts
                    .with_label_values(&["ftp", "unavailable"])
                    .inc();
                return Err(AuthenticationError::new("CMS validation failed"));
            }
        }
    };
    let ingress = match ingress() {
        Ok(ingress) => ingress,
        Err(error) => {
            let _ = error;
            record_ingress_failure(metrics, &tenant_id.to_string());
            metrics
                .authentication_attempts
                .with_label_values(&["ftp", "unavailable"])
                .inc();
            return Err(AuthenticationError::new("FTP ingress unavailable"));
        }
    };
    if master_password != Some(password) {
        metrics
            .authentication_attempts
            .with_label_values(&["ftp", "success"])
            .inc();
    }
    Ok((session, ingress))
}

#[async_trait]
impl Authenticator for FtpAuth {
    async fn authenticate(
        &self,
        username: &str,
        creds: &Credentials,
    ) -> Result<Principal, AuthenticationError> {
        let (session, ingress) = authenticate_with(
            &self.metrics,
            self.master_password.as_deref(),
            username,
            creds.password.as_deref(),
            db::tenant_by_username(&self.pool, username),
            |tenant, password| async move {
                self.cms
                    .validate(&tenant, &password, "validation_login")
                    .await
            },
            || session_ingress(&self.ftp_root),
        )
        .await?;
        let token = Uuid::new_v4().to_string();
        let user = ColomboUser {
            username: username.to_owned(),
            lease: Arc::new(SessionLease {
                session: SessionHandle::new(session),
                ingress,
                metrics: self.metrics.clone(),
            }),
        };
        self.pending.insert(token.clone(), user);
        Ok(Principal { username: token })
    }
}

struct UserProvider {
    pending: Arc<DashMap<String, ColomboUser>>,
    metrics: Arc<Metrics>,
}
impl Debug for UserProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UserProvider").finish_non_exhaustive()
    }
}

#[async_trait]
impl UserDetailProvider for UserProvider {
    type User = ColomboUser;
    async fn provide_user_detail(
        &self,
        principal: &Principal,
    ) -> Result<Self::User, UserDetailError> {
        let (_, user) = self.pending.remove(&principal.username).ok_or_else(|| {
            UserDetailError::UserNotFound {
                username: principal.username.clone(),
            }
        })?;
        self.metrics.ftp_sessions.inc();
        self.metrics
            .ftp_connection_events
            .with_label_values(&["connect"])
            .inc();
        Ok(user)
    }
}

pub struct ColomboStorage {
    inner: Filesystem,
    root: PathBuf,
    uploads: Arc<UploadService>,
}

impl Debug for ColomboStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColomboStorage")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl ColomboStorage {
    fn new(root: PathBuf, uploads: Arc<UploadService>) -> std::io::Result<Self> {
        Ok(Self {
            inner: Filesystem::new(root.clone())?,
            root,
            uploads,
        })
    }

    /// Creates the missing folders in `path`. Each session starts empty, so a
    /// camera configured with a destination folder must not depend on another
    /// session having created it.
    async fn ensure_folders(&self, user: &ColomboUser, path: &Path) -> StorageResult<()> {
        let mut folder = PathBuf::new();
        for component in path.strip_prefix("/").unwrap_or(path).components() {
            folder.push(component);
            if self.inner.metadata(user, &folder).await.is_err() {
                self.inner.mkd(user, &folder).await?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend<ColomboUser> for ColomboStorage {
    type Metadata = Meta;
    fn enter(&mut self, user: &ColomboUser) -> std::io::Result<()> {
        self.root = user.lease.ingress.path().to_path_buf();
        self.inner = Filesystem::new(self.root.clone())?;
        Ok(())
    }
    fn supported_features(&self) -> u32 {
        <Filesystem as StorageBackend<ColomboUser>>::supported_features(&self.inner)
    }
    async fn metadata<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
    ) -> StorageResult<Self::Metadata> {
        self.inner.metadata(user, path).await
    }
    async fn list<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
    ) -> StorageResult<Vec<Fileinfo<PathBuf, Self::Metadata>>> {
        self.inner.list(user, path).await
    }
    async fn get<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
        start: u64,
    ) -> StorageResult<Box<dyn tokio::io::AsyncRead + Send + Sync + Unpin>> {
        self.inner.get(user, path, start).await
    }
    async fn put<P, R>(
        &self,
        user: &ColomboUser,
        input: R,
        path: P,
        start: u64,
    ) -> StorageResult<u64>
    where
        P: AsRef<Path> + Send + Debug,
        R: tokio::io::AsyncRead + Send + Sync + Unpin + 'static,
    {
        let relative = path
            .as_ref()
            .strip_prefix("/")
            .unwrap_or(path.as_ref())
            .to_path_buf();
        if start > 0 {
            // Resuming past the bytes this session holds would pad the picture
            // with zeros. Refuse, so the camera sends it again from the start.
            let held = self.inner.metadata(user, &relative).await?.len();
            if start > held {
                return Err(ErrorKind::PermanentFileNotAvailable.into());
            }
        }
        self.ensure_folders(user, relative.parent().unwrap_or(&relative))
            .await?;
        let bytes = self.inner.put(user, input, &relative, start).await?;
        let filename = relative
            .file_name()
            .and_then(|v| v.to_str())
            .unwrap_or("upload")
            .to_owned();
        let operation_id = self
            .uploads
            .accept_ftp(
                user.lease.session.clone(),
                filename,
                self.root.join(relative),
            )
            .await
            .map_err(|error| StorageError::new(ErrorKind::LocalError, error))?;
        tracing::info!(%operation_id, "FTP upload durably accepted");
        Ok(bytes)
    }
    async fn del<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.del(user, path).await
    }
    async fn mkd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.mkd(user, path).await
    }
    async fn rename<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        from: P,
        to: P,
    ) -> StorageResult<()> {
        self.inner.rename(user, from, to).await
    }
    async fn rmd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.rmd(user, path).await
    }
    async fn cwd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &ColomboUser,
        path: P,
    ) -> StorageResult<()> {
        self.ensure_folders(user, path.as_ref()).await?;
        self.inner.cwd(user, path).await
    }
}

// The builder first checks the storage type against DefaultUser before the custom provider changes it.
#[async_trait]
impl StorageBackend<unftp_core::auth::DefaultUser> for ColomboStorage {
    type Metadata = Meta;
    async fn metadata<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
    ) -> StorageResult<Self::Metadata> {
        self.inner.metadata(user, path).await
    }
    async fn list<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
    ) -> StorageResult<Vec<Fileinfo<PathBuf, Self::Metadata>>> {
        self.inner.list(user, path).await
    }
    async fn get<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
        start: u64,
    ) -> StorageResult<Box<dyn tokio::io::AsyncRead + Send + Sync + Unpin>> {
        self.inner.get(user, path, start).await
    }
    async fn put<P, R>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        input: R,
        path: P,
        start: u64,
    ) -> StorageResult<u64>
    where
        P: AsRef<Path> + Send + Debug,
        R: tokio::io::AsyncRead + Send + Sync + Unpin + 'static,
    {
        self.inner.put(user, input, path, start).await
    }
    async fn del<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.del(user, path).await
    }
    async fn mkd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.mkd(user, path).await
    }
    async fn rename<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        from: P,
        to: P,
    ) -> StorageResult<()> {
        self.inner.rename(user, from, to).await
    }
    async fn rmd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.rmd(user, path).await
    }
    async fn cwd<P: AsRef<Path> + Send + Debug>(
        &self,
        user: &unftp_core::auth::DefaultUser,
        path: P,
    ) -> StorageResult<()> {
        self.inner.cwd(user, path).await
    }
}

pub async fn serve(
    config: Config,
    pool: PgPool,
    cms: CmsClient,
    uploads: Arc<UploadService>,
    metrics: Arc<Metrics>,
) -> anyhow::Result<()> {
    let pending = Arc::new(DashMap::new());
    let root = config.ftp_root.clone();
    let storage_uploads = uploads.clone();
    let auth = Arc::new(FtpAuth {
        pool,
        cms,
        master_password: config.master_password.clone(),
        pending: pending.clone(),
        metrics: metrics.clone(),
        ftp_root: root.clone(),
    });
    let provider = Arc::new(UserProvider { pending, metrics });
    let mut builder = ServerBuilder::new(Box::new(move || {
        ColomboStorage::new(root.clone(), storage_uploads.clone())
            .expect("FTP root must remain available")
    }))
    .user_detail_provider(provider)
    .authenticator(auth)
    .passive_ports(config.passive_ports.clone())
    .pooled_listener_mode()
    .idle_session_timeout(300)
    .shutdown_indicator(async {
        let _ = tokio::signal::ctrl_c().await;
        libunftp::options::Shutdown::new()
    })
    .metrics();
    if let Some(host) = config.passive_external_address.as_deref() {
        builder = builder.passive_host(PassiveHost::Dns(host.to_owned()));
    }
    if let (Some(cert), Some(key)) = (&config.ftps_certificate_path, &config.ftps_private_key_path)
    {
        builder = builder.ftps(cert, key);
    }
    let server = builder.build()?;
    tracing::info!(
        port = config.ftp_port,
        ftps = config.ftps_certificate_path.is_some(),
        "FTP listener ready"
    );
    server
        .listen(format!("0.0.0.0:{}", config.ftp_port))
        .await?;
    Ok(())
}

#[cfg(test)]
mod diagnostic_metric_tests {
    use crate::metrics::Metrics;

    #[test]
    fn unavailable_authentication_metric_uses_bounded_reason_labels() {
        let metrics = Metrics::new("ftp-auth-test").unwrap();
        for reason in [
            "database",
            "connect",
            "timeout",
            "redirect",
            "http_5xx_503",
            "invalid_body",
            "io",
        ] {
            metrics
                .authentication_unavailable
                .with_label_values(&["ftp", "cms_validation", reason])
                .inc();
        }
        let exposition = String::from_utf8(metrics.encode().unwrap()).unwrap();
        for reason in [
            "database",
            "connect",
            "timeout",
            "redirect",
            "http_5xx_503",
            "invalid_body",
            "io",
        ] {
            assert!(exposition.contains(&format!("reason=\"{reason}\"")));
        }
        assert!(exposition.contains("colombo_authentication_attempts_total"));
        assert!(exposition.contains("colombo_authentication_unavailable_total"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{self as support, AuthFault};

    async fn attempt(
        fault: AuthFault,
    ) -> (
        Result<(SessionData, ()), AuthenticationError>,
        String,
        Arc<Metrics>,
    ) {
        let metrics = Metrics::new("auth-unit-test").unwrap();
        let (result, logs) = support::capture_auth(authenticate_with(
            &metrics,
            None,
            "planted-username",
            Some("planted-password"),
            support::auth_lookup(fault),
            |tenant, password| {
                let metrics = metrics.clone();
                async move { support::auth_validate(metrics, fault, tenant, &password).await }
            },
            || {
                if matches!(fault, AuthFault::Ingress) {
                    Err(std::io::Error::other(support::AUTH_SECRETS.join("/")))
                } else {
                    Ok(())
                }
            },
        ))
        .await;
        (result, logs, metrics)
    }

    macro_rules! fault_test {
        ($name:ident, $fault:ident, $stage:literal, $reason:literal) => {
            #[tokio::test]
            async fn $name() {
                let (result, logs, metrics) = attempt(AuthFault::$fault).await;
                assert!(result.is_err());
                support::assert_auth_diagnostic(&metrics, &logs, "ftp", $stage, $reason);
                support::assert_auth_attempt(&metrics, "ftp");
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
    fault_test!(ingress_failure_propagates, Ingress, "ingress", "io");

    #[tokio::test]
    async fn rejected_and_successful_signins_preserve_responses_and_log_levels() {
        for fault in [
            AuthFault::Denied,
            AuthFault::UnknownUser,
            AuthFault::Success,
        ] {
            let (result, logs, _) = attempt(fault).await;
            match fault {
                AuthFault::Denied => {
                    assert!(matches!(result, Err(AuthenticationError::BadPassword)))
                }
                AuthFault::UnknownUser => {
                    assert!(matches!(result, Err(AuthenticationError::BadUser)))
                }
                _ => assert!(result.is_ok()),
            }
            assert!(!logs.contains("WARN"));
            if !matches!(fault, AuthFault::Success) {
                assert!(logs.contains("INFO"));
            }
            for secret in support::AUTH_SECRETS {
                assert!(!logs.contains(secret));
            }
        }
    }
    #[tokio::test]
    async fn successful_support_signin_emits_no_warning_or_username() {
        let metrics = Metrics::new("ftp-support-unit-test").unwrap();
        let (result, logs) = support::capture_auth(authenticate_with(
            &metrics,
            Some("planted-password"),
            "planted-username",
            Some("planted-password"),
            support::auth_lookup(AuthFault::Success),
            |_, _| async { panic!("support sign-in must not call CMS") },
            || Ok(()),
        ))
        .await;
        assert!(result.is_ok());
        assert!(!logs.contains("WARN"));
        assert!(logs.contains("INFO"));
        for secret in support::AUTH_SECRETS {
            assert!(!logs.contains(secret));
        }
    }
}

// Service-backed tests of this module live outside the source file.
#[cfg(test)]
include!("../tests/specs/ftp.db.spec.rs");
