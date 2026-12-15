//! xmpplg library: the spool-file protocol, TOML config, XMPP client,
//! the daemon event loop, and the stateless inbound dedup filter. Shared
//! by the `xmpplg` daemon binary and the `xmpplg-send` helper binary, so
//! the spool file format has a single source of truth (the protocol
//! is the public API).

pub mod config;
pub mod daemon;
pub mod dedup;
pub mod spool;
pub mod xmpp_client;
