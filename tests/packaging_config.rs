//! The packaged example config (packaging/config.toml.example, installed
//! as /usr/share/xmpplg/config.toml.example) must stay parseable by the
//! real schema — `deny_unknown_fields` means any drift between the sample
//! and the config struct breaks every fresh install at first start.

use std::path::PathBuf;
use xmpplg::config::{self, Config, TlsMode};

fn packaged_config() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("packaging/config.toml.example")
}

#[test]
fn packaged_config_parses() {
    let cfg = Config::load(&packaged_config())
        .expect("packaging/config.toml.example must parse with the current config schema");
    // Defaults exercised: spool root, port, tls mode, handler timeout.
    // The spool default is environment-dependent ($XDG_RUNTIME_DIR/xmpplg
    // under a user manager, /run/xmpplg otherwise), so compare against the
    // same resolver function.
    assert_eq!(cfg.spool, config::default_spool_root());
    assert_eq!(cfg.account.name, "agent-1");
    assert_eq!(cfg.account.port, 5222);
    assert_eq!(cfg.account.tls, TlsMode::Starttls);
    assert_eq!(cfg.account.handler_timeout_secs, 30);
    assert_eq!(cfg.account.on_message, None);
}
