use std::path::PathBuf;

use clap::Parser;
use xmpplg::{config, daemon};

/// Warn (once, at startup) when the config file — which holds the account
/// password in cleartext — is readable or writable by anyone but its
/// owner. Best-effort: a stat failure here must never block startup.
#[cfg(unix)]
fn warn_if_config_world_accessible(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    match std::fs::metadata(path) {
        Ok(md) => {
            if md.permissions().mode() & 0o077 != 0 {
                tracing::warn!(
                    config = %path.display(),
                    "config file is accessible to other users and contains the \
                     account password in cleartext; consider `chmod 600`"
                );
            }
        }
        Err(e) => tracing::debug!("can't stat config for permission check: {e}"),
    }
}

#[derive(Parser)]
#[command(
    name = "xmpplg",
    version,
    about = "XMPP gateway daemon bridging LLM coding agents and XMPP via a spool-file protocol"
)]
struct Cli {
    /// Path to TOML config file
    /// (default: ~/.config/xmpplg/config.toml)
    #[arg(long)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "xmpplg=info,warn".parse().unwrap()),
        )
        .init();

    let used_default_config = cli.config.is_none();
    let config_path = match cli.config {
        Some(p) => p,
        None => config::default_config_path()?,
    };
    let cfg = config::Config::load(&config_path).map_err(|e| {
        if used_default_config {
            anyhow::anyhow!(
                "{e:#}\n\nhint: copy /usr/share/xmpplg/config.toml.example to {} and edit it",
                config_path.display()
            )
        } else {
            e
        }
    })?;
    #[cfg(unix)]
    warn_if_config_world_accessible(&config_path);
    if matches!(cfg.account.tls, config::TlsMode::Off) {
        tracing::warn!(
            "TLS is OFF: the account password and all messages travel in \theclear — \"starttls\" (default) or \"direct\" recommended"
        );
    }
    tracing::info!(
        jid = %cfg.account.jid,
        server = %cfg.account.server,
        port = cfg.account.port,
        spool = %cfg.account_spool_dir().display(),
        tls = ?cfg.account.tls,
        allow_from = ?cfg.account.allow_from,
        "loaded config"
    );
    if cfg.account.allow_from.is_none() && cfg.account.on_message.is_some() {
        tracing::warn!(
            "no account.allow_from set while on_message is configured: ANY XMPP \nsender can drive the handler/agent as this user — consider restricting allow_from"
        );
    }

    daemon::run(&cfg).await
}
