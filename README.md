# xmpp-llm-gateway

**xmpplg** — a gateway daemon between XMPP chat and LLM coding agents.

Message yourself (or your bot account) over XMPP; the daemon hands each
incoming message to a handler program you choose, which runs your coding
agent and sends the reply back over XMPP. Works with any agent that has a
CLI — pi, hermes, claude, or something you write yourself. Ships as a
per-user `.deb`; no root required.

## How it works

The spool-file protocol is the entire interface — the same idea xmppcd
popularized, with ephemeral semantics:

```text
$XDG_RUNTIME_DIR/xmpplg/<account-name>/   (per-user tmpfs)
├── in/    received messages land here as files, then the on_message
│          handler runs and the file is DELETED when the handler exits
└── out/   outgoing messages: a producer writes a `To: <jid>` file and
           MOVES it into out/; the daemon sends it and unlinks it
```

- The spool is IPC state, **not durable storage** — see
  [Delivery guarantees](#delivery-guarantees-stateless-and-deliberately-lossy)
  below for what that means in practice.
- Files must be *moved* into `out/` (atomic rename), not created in
  place. `xmpplg-send` does this for you (temp file + fsync + atomic
  rename, mode 0644).
- Outgoing files are only processed while the XMPP connection is online;
  failures retry after a 15s cooldown.
- The daemon auto-replies `subscribed`/`unsubscribed` to presence
  subscribe requests, like the original.

## Delivery guarantees: stateless, and deliberately lossy

The gateway is **stateless by design**: no message database, no dedup
store, no session log. The tmpfs spool is the only state, it is
ephemeral, and the sole per-run memory is the inbound filter (daemon
start time and the last delivered message's id + time) — in RAM, nothing
on disk, nothing that survives a restart. Your agent keeps its own
conversation history; the gateway is a wire, not a logger.

The contract this buys is a simple one: **if your agent does not ack a
message, it was lost — send it again.** There is no "maybe the daemon
will pick it up later" ambiguity, and that is intentional; queue
fidelity was traded for simplicity.

Edge cases, and what actually happens:

- **Daemon restart:** on a *graceful* stop the daemon clears its spool,
  so anything queued in `out/` but not yet sent, and any message
  mid-handling in `in/`, is gone. After a crash the tmpfs residue
  survives until your login session ends, and leftover `out/` files are
  picked up on the next run. Messages the server held in its inbox while the daemon was down
  do arrive at startup — but they are stamped before startup, so the
  filter drops them. Re-send them.
- **Server offline, daemon running:** outgoing files stay in `out/` and
  go out when the connection returns. A stanza that times out mid-send
  stays queued, so a message can occasionally be delivered twice —
  duplicates are preferred over silent loss. Incoming messages wait in
  the server's inbox and arrive on reconnect.
- **Server replays its inbox:** some servers re-deliver their whole
  undelivered inbox on every session establish. Replays are dropped by
  the in-memory filter — same stanza id as the last delivery, or stamped
  older than it — before they ever reach `in/`.
- **Accepted imperfections:** a genuinely new message the server stamps
  older than the last delivery can be dropped as stale (replay bursts
  can arrive out of order), and clock skew between you and the server
  can flip a decision either way. These corner cases are known and left
  unfixed unless they start to bite.

## Install

Download the `.deb` from
[Releases](https://github.com/ajsnet/xmpp-llm-gateway/releases) and:

```sh
sudo apt install ./xmpplg_*_amd64.deb
```

### Upgrading from pre-rename builds (package `xmppcd`)

Builds from before the rename install *alongside* `xmpplg` (dpkg does not
migrate them). Copy your config over and retire the old service:

```sh
mkdir -p ~/.config/xmpplg
cp ~/.config/xmppcd/config.toml ~/.config/xmpplg/config.toml
systemctl --user disable --now xmppcd
sudo apt remove xmppcd
```

The spool (`$XDG_RUNTIME_DIR/xmppcd`) is ephemeral — nothing to migrate.
If your `on_message` handler hard-codes the old spool path or calls the
old `xmpp-send` helper, update it: the example handler below resolves the
spool from your config, so it survives path changes.

## Set up (per user, no root)

The daemon is a **systemd user service** — it runs unprivileged as you.

```sh
mkdir -p ~/.config/xmpplg
cp /usr/share/xmpplg/config.toml.example ~/.config/xmpplg/config.toml
$EDITOR ~/.config/xmpplg/config.toml   # jid, server, password
systemctl --user enable --now xmpplg
```

To keep it running when nobody is logged in (and at boot):

```sh
loginctl enable-linger $USER
```

## Wire up your agent

The `[account] on_message` setting names a program the daemon runs as
`<on_message> <message-file-path>` for every incoming message. See
[`examples/xmpp-in-handler.sh`](examples/xmpp-in-handler.sh) for a
complete, agent-agnostic example: sender allow-list, single-flight
serialization, session rotation with the magic word `new`, detached
long-running agent execution, reply retries, and dead-lettering. Install
it somewhere on your PATH, edit its config block, then point the daemon
at it:

```toml
on_message = "/home/you/.local/bin/xmpp-in-handler"
```

Send a message yourself from any XMPP client:

```sh
xmpplg-send you@example.com "hello from the command line"
# or let it resolve the spool from your config:
xmpplg-send you@example.com "hello"
```

## Configuration reference

`~/.config/xmpplg/config.toml` (see `packaging/config.toml.example`,
kept parseable by CI):

| Key | Meaning |
|---|---|
| `spool` | spool root; default `$XDG_RUNTIME_DIR/xmpplg` (`/run/xmpplg` outside a user manager) |
| `account.name` | spool directory name under the root (`[A-Za-z0-9._-]+`) |
| `account.jid` | bare JID to log in as (`user@server`) |
| `account.server` / `account.port` | XMPP server (default 5222) |
| `account.password` | account password |
| `account.tls` | `"starttls"` (default), `"direct"` (port 5223), or `"off"` |
| `account.allow_from` | optional sender allow-list of bare JIDs; **unset accepts ANY sender** — set it whenever `on_message` runs an agent |
| `account.on_message` | handler program for incoming messages (default: none) |
| `account.handler_timeout_secs` | handler kill deadline, default 30 (safety net; handlers that detach their own long-running work are immune) |

Unknown keys are rejected — the daemon will not start on a typo.

Environment: `RUST_LOG` controls verbosity (stderr by default);
`XMPLLG_SPOOL` overrides the spool directory for `xmpplg-send`.

Security notes: the daemon enforces `allow_from` before a message ever
reaches the spool or handler; the example handler additionally keeps its
own sender check and single-flight lock. The account password sits in
the config file in cleartext — keep it `chmod 600`. Spool directories are
created mode 0700.

## Development

```sh
cargo build                 # dev build
cargo test                  # unit + spool-protocol tests (no live server)
cargo clippy -- -D warnings
cargo fmt --check
```

CI (GitHub Actions) builds the `.deb` with cargo-deb, publishes it as a
GitHub Release, and smoke-tests installation on debian:trixie and
ubuntu:24.04. See [`docs/`](docs/) for architecture and design rationale,
the spool protocol, and packaging notes.

## License

GPL-3.0-only (links MPL-2.0 xmpp-rs libraries; both notices ship in the
`.deb`).

## Credits

Inspired by [xmppcd](https://github.com/stanson/xmppcd), the 2010 C daemon
for embedded systems. This is a from-scratch Rust rewrite on top of
[xmpp-rs](https://github.com/hades/xmpp-rs) with a different purpose; the
original C source lives in the upstream repository.
