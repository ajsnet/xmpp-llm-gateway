//! `xmpplg-send` — thin helper that queues an outgoing message into the
//! xmpplg spool (parity with the legacy shell script of the same name).
//!
//! Usage: `xmpplg-send <to> <message>` — writes a `To: <jid>` file and
//! atomically moves it into `<account-spool>/out/`, where the daemon picks
//! it up. No XMPP, no network: the spool protocol is
//! the whole interface, so this binary works even while the daemon is
//! disconnected or the spool is offline-queued (the daemon sends on its
//! next `Online`).

use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use xmpplg::{config, spool};

#[derive(Parser)]
#[command(
    name = "xmpplg-send",
    version,
    about = "Queue an outgoing XMPP message into the xmpplg spool",
    after_help = "Spool directory resolution: --spool, else the XMPLLG_SPOOL \
                  environment variable, else the daemon config file's \
                  spool root + account name (if the config exists). The \
                  spool directory is the ACCOUNT directory containing \
                  in/ and out/ (layout: <spool-root>/<account-name>)."
)]
struct Cli {
    /// Account spool directory (contains in/ and out/; overrides the config file)
    #[arg(long, env = "XMPLLG_SPOOL")]
    spool: Option<PathBuf>,

    /// Config file to read the spool root and account name from
    /// (default: ~/.config/xmpplg/config.toml)
    #[arg(long)]
    config: Option<PathBuf>,

    /// Recipient JID
    jid: String,

    /// Message body. `allow_hyphen_values` so bodies starting with `-`
    /// (markdown dashes, diff output, …) are values, not flags; users
    /// can still force flag-parsing with an explicit `--`.
    #[arg(allow_hyphen_values = true)]
    body: String,
}

/// Where to put the spool file: explicit flag wins, then the daemon's
/// config file (single source of truth on an installed system: spool root
/// and account name). With neither there is nothing to resolve — the
/// account directory name cannot be guessed — so error out clearly
/// instead of writing to a made-up path.
fn resolve_spool(cli: &Cli) -> anyhow::Result<PathBuf> {
    if let Some(dir) = &cli.spool {
        return Ok(dir.clone());
    }
    let config_path = match &cli.config {
        Some(p) => p.clone(),
        None => config::default_config_path()?,
    };
    if config_path.is_file() {
        let cfg = config::Config::load(&config_path)
            .with_context(|| format!("reading spool path from {}", config_path.display()))?;
        return Ok(cfg.account_spool_dir());
    }
    anyhow::bail!(
        "cannot resolve spool directory: pass --spool <dir> (the account \
         spool directory containing in/ and out/) or provide a config file \
         at {} (copy /usr/share/xmpplg/config.toml.example there if needed)",
        config_path.display()
    );
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let spool_dir = resolve_spool(&cli)?;
    spool::queue_outgoing(&spool_dir, &cli.jid, &cli.body)
        .with_context(|| format!("queueing message to {}", cli.jid))?;
    // Success is silent (legacy parity); the daemon logs the actual send.
    Ok(())
}
