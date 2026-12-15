use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::Deserialize;

fn default_port() -> u16 {
    5222
}

/// Default handler runtime bound for the `on_message` hook. Handler
/// runtimes are single-digit seconds in practice; the timeout is a safety
/// net only. On expiry the handler is killed, the message file
/// deleted, and a warning logged.
fn default_handler_timeout_secs() -> u64 {
    30
}

/// Default spool ROOT. `/run` is guaranteed tmpfs on every
/// systemd distro, has no tmpfiles cleaner, and is not namespaced by
/// `PrivateTmp=` — unlike `/tmp`. Under the per-user
/// service the default is `$XDG_RUNTIME_DIR/xmpplg` — per-user
/// tmpfs, guaranteed to exist in a systemd user manager, removed when the
/// user's last session ends (unless lingering). The `/run/xmpplg`
/// fallback only matters for root/system-wide runs outside a user manager.
pub fn default_spool_root() -> PathBuf {
    match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir).join("xmpplg"),
        _ => PathBuf::from("/run/xmpplg"),
    }
}

/// Default config file location: `$XDG_CONFIG_HOME/xmpplg/config.toml`,
/// falling back to `$HOME/.config/xmpplg/config.toml` (XDG base-dir spec:
/// empty/unset `$XDG_CONFIG_HOME` means `$HOME/.config`). The packaged
/// example lives at /usr/share/xmpplg/config.toml.example; there is no
/// /etc conffile anymore — the daemon is a per-user service.
pub fn default_config_path() -> anyhow::Result<PathBuf> {
    let config_home = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })
        .context("neither $XDG_CONFIG_HOME nor $HOME is set; pass --config <path>")?;
    Ok(config_home.join("xmpplg").join("config.toml"))
}

/// TLS mode. Maps the legacy flags:
/// - `starttls` (default) ≈ legacy default/require-tls: STARTTLS upgrade on
///   the plain port; the server must advertise STARTTLS or we never connect.
/// - `direct` ≈ legacy legacy-ssl: implicit TLS (typically port 5223).
/// - `off` ≈ legacy disable-tls: plaintext, no TLS at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TlsMode {
    #[default]
    Starttls,
    Direct,
    Off,
}

/// TOML config, by default at ~/.config/xmpplg/config.toml (options
/// parity with legacy /etc/xmppcd.conf, not file-format parity).
///
/// Layout: a top-level `spool` root plus ONE `[account]` table.
/// Multi-account (`[[account]]`) is a future step — until the daemon reads
/// more than one account, an array-of-tables must be rejected rather than
/// silently ignored (footgun). `deny_unknown_fields` plus the single
/// `account: Account` struct field gives us that for free: `[[account]]`
/// deserializes as a sequence and fails.
///
/// Legacy options deliberately NOT carried over:
/// `user`/`group` (systemd User=/Group=), `daemon`/`syslog`,
/// `verbose` (RUST_LOG), `keepalive-*` (tokio-xmpp exposes no TCP
/// keepalive), `persist` (the xmpp agent always reconnects with built-in
/// exponential backoff).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Spool root; the account's directory is `<spool>/<account.name>/`,
    /// containing `in/` and `out/` (ephemeral tmpfs layout).
    #[serde(default = "default_spool_root")]
    pub spool: PathBuf,
    /// The single XMPP account this daemon serves (one daemon, one
    /// config; multi-account is a future `[[account]]` step).
    pub account: Account,
}

/// One XMPP account: connection credentials plus the spool-directory
/// naming and the inbound push hook.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    /// Spool directory name under the spool root (e.g. `agent-1`). Configured
    /// SEPARATELY from the XMPP username so directory names never contain
    /// `@` or need escaping. Validated as a single path component
    /// (see [`validate_account_name`]).
    pub name: String,
    /// Bare JID to log in as (e.g. `ajs@blah.im`)
    pub jid: String,
    /// XMPP server hostname (e.g. example.com)
    pub server: String,
    /// Server port (default 5222)
    #[serde(default = "default_port")]
    pub port: u16,
    /// Account password
    pub password: String,
    /// TLS mode: "starttls" (default), "direct" or "off"
    #[serde(default)]
    pub tls: TlsMode,
    /// Inbound sender allow-list. When set, only messages whose bare JID
    /// appears here are delivered to the spool / handler; everything else
    /// is dropped at the gateway (logged). `None` (default) accepts ANY
    /// sender — a significant exposure when `on_message` runs an agent,
    /// so restricting this is strongly recommended. Entries must be bare
    /// JIDs with a username (`user@example.com`), validated at load.
    #[serde(default)]
    pub allow_from: Option<Vec<String>>,
    /// Optional program launched as `<on_message> <message-file-path>` for
    /// every inbound message. The daemon deletes the message file when the
    /// program exits — not at launch, which would race the handler's
    /// open(). The handler runs AS THE DAEMON USER.
    pub on_message: Option<PathBuf>,
    /// Upper bound on the `on_message` handler's runtime (default 30s).
    /// On expiry: kill the handler, delete the file, log a warning
    /// (safety net only; messages can be re-sent if needed).
    #[serde(default = "default_handler_timeout_secs")]
    pub handler_timeout_secs: u64,
}

impl Config {
    /// The account's spool directory: `<root>/<name>`, containing `in/`
    /// and `out/`. Single source of truth for the path — the daemon,
    /// xmpplg-send, and tests all derive it from here.
    pub fn account_spool_dir(&self) -> PathBuf {
        self.spool.join(&self.account.name)
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let cfg: Config = config::Config::builder()
            .add_source(config::File::new(
                path.to_string_lossy().as_ref(),
                config::FileFormat::Toml,
            ))
            .build()
            .with_context(|| format!("failed to read config {}", path.display()))?
            .try_deserialize()
            .context("invalid config file")?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> anyhow::Result<()> {
        validate_account_name(&self.account.name)
            .with_context(|| format!("invalid account.name {:?}", self.account.name))?;
        if let Some(list) = &self.account.allow_from {
            for entry in list {
                validate_allow_entry(entry)
                    .with_context(|| format!("invalid account.allow_from entry {entry:?}"))?;
            }
        }
        Ok(())
    }
}

/// An `allow_from` entry must be a bare JID with a username:
/// `user@domain`, no resource. Domain-only JIDs would never match a chat
/// sender and silently disable the guard, so they are rejected like the
/// account JID is (see xmpp_client.rs).
pub fn validate_allow_entry(entry: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!entry.is_empty(), "allow_from entry is empty");
    anyhow::ensure!(
        !entry.contains('/'),
        "allow_from entry may not carry a resource (/...)"
    );
    let bare: jid::BareJid = entry
        .parse()
        .map_err(|e| anyhow::anyhow!("not a valid bare JID: {e}"))?;
    anyhow::ensure!(
        bare.node().is_some(),
        "allow_from entry has no username — use \"user@example.com\""
    );
    Ok(())
}

/// The account spool-directory name must be a safe single path component:
/// `[A-Za-z0-9._-]+`, no leading dot (no hidden dirs), never `..`
/// (no traversal). Deliberately stricter than "some filesystem allows it".
pub fn validate_account_name(name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!name.is_empty(), "account name is empty");
    anyhow::ensure!(name != "..", "account name may not be '..'");
    anyhow::ensure!(
        !name.starts_with('.'),
        "account name may not start with '.'"
    );
    anyhow::ensure!(
        name.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')),
        "account name may only contain [A-Za-z0-9._-]"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_cfg(toml: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, toml).unwrap();
        (dir, path)
    }

    #[test]
    fn parses_minimal_config() {
        let (_dir, path) = write_cfg(
            r#"
            [account]
            name = "agent-1"
            jid = "bot@example.com"
            server = "example.com"
            password = "secret"
            "#,
        );
        let cfg = Config::load(&path).unwrap();
        // Environment-dependent default ($XDG_RUNTIME_DIR/xmpplg under
        // a user manager, /run/xmpplg otherwise) — compare against the
        // same function rather than a hard-coded path.
        assert_eq!(cfg.spool, default_spool_root());
        assert_eq!(cfg.account.name, "agent-1");
        assert_eq!(cfg.account.jid, "bot@example.com");
        assert_eq!(cfg.account.server, "example.com");
        assert_eq!(cfg.account.port, 5222);
        assert_eq!(cfg.account.tls, TlsMode::Starttls);
        assert_eq!(cfg.account.handler_timeout_secs, 30);
        assert_eq!(cfg.account.on_message, None);
        assert_eq!(
            cfg.account_spool_dir(),
            default_spool_root().join("agent-1")
        );
    }

    #[test]
    fn parses_full_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            format!(
                r#"
                spool = "{}"

                [account]
                name = "agent-1"
                jid = "ajs@blah.im"
                server = "blah.im"
                port = 5223
                password = "secret"
                tls = "direct"
                on_message = "/usr/local/bin/handle.sh"
                handler_timeout_secs = 10
                "#,
                dir.path().display()
            ),
        )
        .unwrap();
        let cfg = Config::load(&path).unwrap();
        assert_eq!(cfg.spool, dir.path());
        assert_eq!(cfg.account.port, 5223);
        assert_eq!(cfg.account.tls, TlsMode::Direct);
        assert_eq!(
            cfg.account.on_message.as_deref(),
            Some(Path::new("/usr/local/bin/handle.sh"))
        );
        assert_eq!(cfg.account.handler_timeout_secs, 10);
        assert_eq!(cfg.account_spool_dir(), dir.path().join("agent-1"));
    }

    #[test]
    fn parses_tls_modes() {
        for (tls, expected) in [
            ("starttls", TlsMode::Starttls),
            ("direct", TlsMode::Direct),
            ("off", TlsMode::Off),
        ] {
            let (_dir, path) = write_cfg(&format!(
                r#"
                [account]
                name = "a"
                jid = "bot@example.com"
                server = "example.com"
                password = "secret"
                tls = "{tls}"
                "#
            ));
            assert_eq!(Config::load(&path).unwrap().account.tls, expected);
        }
    }

    #[test]
    fn rejects_unknown_fields() {
        let (_dir, path) = write_cfg(
            r#"
            daemonize = true

            [account]
            name = "a"
            jid = "bot@example.com"
            server = "example.com"
            password = "secret"
            "#,
        );
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn rejects_account_array_of_tables() {
        // Multi-account is a future step; until the daemon reads more
        // than one account, `[[account]]` must fail loudly rather than be
        // silently ignored. A sequence does not deserialize into the
        // single `Account` struct, so this errors.
        let (_dir, path) = write_cfg(
            r#"
            [[account]]
            name = "a"
            jid = "bot@example.com"
            server = "example.com"
            password = "secret"

            [[account]]
            name = "b"
            jid = "other@example.com"
            server = "example.com"
            password = "secret2"
            "#,
        );
        let err = format!("{:#}", Config::load(&path).unwrap_err());
        assert!(
            err.to_lowercase().contains("account"),
            "error should mention the account field: {err}"
        );
    }

    #[test]
    fn rejects_unsafe_account_names() {
        for name in [
            "",
            "..",
            ".hidden",
            "with space",
            "sla/sh",
            "ünicode",
            "a\\b",
        ] {
            let (_dir, path) = write_cfg(&format!(
                r#"
                [account]
                name = "{name}"
                jid = "bot@example.com"
                server = "example.com"
                password = "secret"
                "#
            ));
            assert!(
                Config::load(&path).is_err(),
                "name {name:?} should be rejected"
            );
        }
    }

    #[test]
    fn accepts_safe_account_names() {
        for name in ["agent-1", "a.b_c-d", "P1", "agent2", "x"] {
            assert!(validate_account_name(name).is_ok(), "name {name:?}");
        }
    }

    #[test]
    fn allow_from_defaults_to_none_and_parses() {
        let (_dir, path) = write_cfg(
            r#"
            [account]
            name = "a"
            jid = "bot@example.com"
            server = "example.com"
            password = "secret"
            "#,
        );
        let cfg = Config::load(&path).unwrap();
        assert_eq!(cfg.account.allow_from, None);

        let (_dir, path) = write_cfg(
            r#"
            [account]
            name = "a"
            jid = "bot@example.com"
            server = "example.com"
            password = "secret"
            allow_from = ["me@example.com", "other@example.net"]
            "#,
        );
        let cfg = Config::load(&path).unwrap();
        let expected: Vec<String> = ["me@example.com", "other@example.net"]
            .map(str::to_string)
            .to_vec();
        assert_eq!(cfg.account.allow_from.as_ref(), Some(&expected));
    }

    #[test]
    fn allow_from_rejects_bad_entries() {
        for bad in [
            "",
            "example.com",          // domain-only: would never match a sender
            "user@example.com/lap", // resource not allowed
            "not a jid",
        ] {
            let (_dir, path) = write_cfg(&format!(
                r#"
                [account]
                name = "a"
                jid = "bot@example.com"
                server = "example.com"
                password = "secret"
                allow_from = ["{bad}"]
                "#
            ));
            assert!(
                Config::load(&path).is_err(),
                "entry {bad:?} should be rejected"
            );
        }
    }
}
