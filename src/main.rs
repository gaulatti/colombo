use std::{process::ExitCode, sync::Arc};

use anyhow::{Context, Result};
use colombo::{
    cms::CmsClient,
    config::{Config, McpSettings},
    db, ftp,
    http::{self, AppState},
    mcp::{
        McpDeps, McpState, SystemClock, authorizer,
        oauth::{CognitoClient, CognitoHttp},
        tools::PoolProbe,
    },
    metrics::Metrics,
    upload::UploadService,
};

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "colombo=info,libunftp=info".into()),
        )
        .json()
        .init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = ?err, "Colombo stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let config = Config::load()?;
    tracing::info!(config = ?config, "starting Colombo");
    let pool = db::connect(&config)
        .await
        .context("database startup failed")?;
    let metrics = Metrics::new(&config.build_version)?;
    let cms = CmsClient::new(metrics.clone())?;
    let uploads = UploadService::new(
        pool.clone(),
        cms.clone(),
        metrics.clone(),
        config.spool_path.clone(),
    )
    .await
    .context("durable upload spool startup failed")?;
    let settings = McpSettings::from_env()?;
    let cognito = match (settings.cognito_domain, settings.cognito_client_id) {
        (Some(domain), Some(client_id)) => Some(CognitoClient { domain, client_id }),
        _ => None,
    };
    let mcp = McpState::new(McpDeps {
        authorizer: Arc::new(authorizer::production(settings.pompeii_target)),
        spool: uploads.spool(),
        probe: Arc::new(PoolProbe::new(pool.clone())),
        cognito,
        exchange: Arc::new(CognitoHttp::new()?),
        clock: Arc::new(SystemClock),
        metrics: metrics.clone(),
    })?;
    let state = AppState {
        pool: pool.clone(),
        cms: cms.clone(),
        uploads: uploads.clone(),
        metrics: metrics.clone(),
        metrics_token: Arc::from(config.metrics_token.clone().unwrap_or_default()),
    };
    let http = http::serve(config.http_port, state, Arc::new(mcp));
    if config.ftp_enabled {
        tokio::try_join!(
            async { http.await.context("HTTP listener failed") },
            ftp::serve(config, pool, cms, uploads, metrics)
        )?;
    } else {
        http.await?;
    }
    Ok(())
}
