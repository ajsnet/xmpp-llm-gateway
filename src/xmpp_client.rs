use xmpp::jid::BareJid;
use xmpp::tokio_xmpp::connect::{
    DirectTlsServerConnector, DnsConfig, StartTlsServerConnector, TcpServerConnector,
};
use xmpp::{Agent, ClientBuilder, ClientType};

use crate::config::{Config, TlsMode};

/// Construct the high-level xmpp-rs agent for the configured credentials
/// and TLS mode.
///
/// `ClientBuilder::build()` starts the background connect/reconnect loop
/// immediately: the agent retries forever with built-in exponential
/// backoff, 1s doubling up to a 30s cap. The legacy fixed 5s delay is
/// deliberately not reproduced — tokio-xmpp exposes no reconnect-delay knob.
///
/// The server address is used verbatim (`DnsConfig::no_srv`); legacy did not
/// do SRV lookups either, it took server/port from the config file.
pub fn build_agent(cfg: &Config) -> anyhow::Result<Agent> {
    let acct = &cfg.account;
    let bare: BareJid = acct
        .jid
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid JID {:?}: {e}", acct.jid))?;
    // The jid crate accepts domain-only JIDs ("example.com" parses with
    // node == None), but tokio-xmpp's client_auth does
    // `jid.node().unwrap()` (login.rs:119) — a node-less jid PANICS inside
    // the agent's background task, crashing the worker. Reject it here with
    // a clear message instead (found via E2E, session 9).
    anyhow::ensure!(
        bare.node().is_some(),
        "account.jid {:?} has no username — use the full bare JID \"user@server\" (domain-only JIDs like \"{}\" are not valid for login)",
        acct.jid,
        bare.domain()
    );
    let dns = DnsConfig::no_srv(&acct.server, acct.port);
    // ClientBuilder is generic over the connector type, so each TLS mode
    // needs its own build chain.
    let agent = match acct.tls {
        TlsMode::Starttls => {
            ClientBuilder::new_with_connector(bare, &acct.password, StartTlsServerConnector(dns))
                .set_client(ClientType::Bot, "xmpplg")
                .build()
        }
        TlsMode::Direct => {
            ClientBuilder::new_with_connector(bare, &acct.password, DirectTlsServerConnector(dns))
                .set_client(ClientType::Bot, "xmpplg")
                .build()
        }
        TlsMode::Off => {
            ClientBuilder::new_with_connector(bare, &acct.password, TcpServerConnector(dns))
                .set_client(ClientType::Bot, "xmpplg")
                .build()
        }
    };
    Ok(agent)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg(jid: &str) -> Config {
        Config {
            spool: "/run/xmpplg".into(),
            account: crate::config::Account {
                name: "test".into(),
                server: "example.com".into(),
                port: 5222,
                jid: jid.into(),
                password: "secret".into(),
                tls: TlsMode::default(),
                on_message: None,
                handler_timeout_secs: 30,
                allow_from: None,
            },
        }
    }

    /// Smoke test: the xmpp 0.7 agent API constructs without a live server.
    /// Note: ClientBuilder::build() needs a tokio reactor (it sets up the
    /// stanza stream and starts connecting in the background), hence
    /// #[tokio::test].
    #[tokio::test]
    async fn agent_builds_without_io() {
        // Construction alone must not panic. The background connect attempt
        // will fail (no server) and retry with backoff; that is fine — the
        // agent is dropped when the test ends. bound_jid() is only Some()
        // after the server binds a resource (post-connect), so don't assert
        // on it here.
        let _agent = build_agent(&test_cfg("bot@example.com")).unwrap();
    }

    #[tokio::test]
    async fn all_tls_modes_build() {
        for tls in [TlsMode::Starttls, TlsMode::Direct, TlsMode::Off] {
            let mut cfg = test_cfg("bot@example.com");
            cfg.account.tls = tls;
            let _agent = build_agent(&cfg).unwrap();
        }
    }

    #[test]
    fn domain_only_jid_rejected() {
        // "ai-agent" parses as a VALID domain-only BareJid (node = None),
        // but tokio-xmpp unwraps node during login — must be rejected up
        // front, not panicked on in the agent task.
        // (Agent lacks Debug, so no unwrap_err() here.)
        let Err(err) = build_agent(&test_cfg("ai-agent")) else {
            panic!("domain-only JID should be rejected");
        };
        let err = err.to_string();
        assert!(err.contains("user@server"), "unhelpful error: {err}");
    }

    #[test]
    fn invalid_jid_rejected() {
        // Note: "not-a-jid" is actually *valid* (empty localpart = server
        // JID), so use something with a space.
        assert!(build_agent(&test_cfg("not a jid")).is_err());
    }
}
