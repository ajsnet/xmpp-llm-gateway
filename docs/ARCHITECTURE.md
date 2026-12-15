# Architecture

How xmpplg works, and why it is built this way. This document is the
contributor's map: read it together with [`SPOOL-PROTOCOL.md`](SPOOL-PROTOCOL.md)
(the public interface) and [`PACKAGING.md`](PACKAGING.md) (build/release).

## What it is

xmpplg is a single-process Rust daemon that bridges XMPP chat and an LLM
coding agent. It is a *wire, not a logger*: incoming chat messages are
handed to a handler program you configure, which runs your agent; the
agent's replies are sent back over XMPP. The daemon keeps no message
database, no session log, and no dedup store on disk.

Components:

- **`xmpplg`** (daemon) — XMPP connection, spool watcher, inbound filter,
  handler lifecycle. Source: `src/` (`main.rs`, `daemon.rs`, `xmpp_client.rs`,
  `spool.rs`, `dedup.rs`, `config.rs`).
- **`xmpplg-send`** (helper CLI) — thin producer side of the spool protocol:
  validates a recipient/body, then atomically moves a message file into
  `out/`. Shares the spool code with the daemon via the lib target
  (`src/lib.rs`) so there is ONE source of truth for file formats.
- **Example handler** (`examples/xmpp-in-handler.sh`) — a complete,
  agent-agnostic `on_message` implementation: sender allow-list,
  single-flight serialization, session rotation, detached long-running
  agent execution, reply retries, dead-lettering.

The spool-file protocol is the *entire* integration surface. Anything that
can read/write files can talk to the gateway — including the agent itself.

## Data flow

```text
XMPP server ──▶ xmpplg ──▶ inbound filter ──▶ in/<id> file ──▶ on_message handler
                                                                   │ (agent runs,
                                                                   ▼  replies)
XMPP server ◀── xmpplg ◀── out/<id> file ◀── atomic move ◀── xmpplg-send
```

Inbound: a received chat message is written to `in/<sec>.<usec>`; if an
`on_message` handler is configured, the daemon runs
`<on_message> <message-file-path>` and **deletes the file when the handler
exits** (not at launch — that races the handler's `open()`).

Outbound: a producer writes a `To: <jid>` file and *moves* it into `out/`
(atomic rename; see the protocol doc). The daemon scans `out/` **only while
online**, sends each file, and unlinks it on success. Failures leave the
file in place with a 15 s retry cooldown.

Steady state: both `in/` and `out/` are empty.

## Design decisions and rationale

### 1. The spool is ephemeral IPC state, not storage

The spool lives on per-user tmpfs (`$XDG_RUNTIME_DIR/xmpplg` by default).
The **daemon** owns its lifecycle — it creates `<account>/{in,out}` at
startup (dirs forced to mode 0700, so a custom or fallback spool path can
never be world-writable) and best-effort clears them on graceful
shutdown. There is deliberately no `RuntimeDirectory=` in the unit: the
spool root is a config key, which a unit directive cannot express.
Nothing survives a *normal* restart, and that is the point:

- Queue fidelity was traded for simplicity. The contract: **if your agent
  does not ack a message, it was lost — send it again.** There is no "maybe
  the daemon will pick it up later" ambiguity.
- The agent keeps its own conversation history; duplicating it in the
  gateway would mean a second source of truth that can drift.
- One owner of the lifecycle: the daemon process itself — no reliance on
  unit-manager semantics that differ between system and user managers.

Known consequences, accepted deliberately: on a *graceful* stop, messages
queued in `out/` are gone (cleared with the spool); after a **crash** the
tmpfs residue survives until the login session ends, and leftover `out/`
files are picked up on the next run (bonus at-least-once delivery, not a
contract). Messages the server held while the daemon was down
arrive at startup but are stamped before startup, so the inbound filter
drops them (re-send them); a stanza that times out mid-send stays queued,
so duplicates are possible — duplicates are preferred over silent loss.

### 2. Per-user service, no root anywhere

The daemon runs as an ordinary Linux user under a **systemd user unit**
(`/usr/lib/systemd/user/xmpplg.service`), foreground (`Type=simple`);
systemd owns daemonization and restart. Rationale:

- The deployment model is one Linux user hosting N XMPP personalities;
  handlers run in that user's own permission universe. There is no
  privilege boundary to cross, so no root, no setuid, no dedicated service
  user, no groups.
- A minimal CLI (`--config <path>` + clap's `--version`/`--help`) follows
  from that: no connection overrides (config is the single source of
  truth), no daemonize flag, no `-v` (verbosity is `RUST_LOG`).
- Config is strict TOML at `~/.config/xmpplg/config.toml` with
  `deny_unknown_fields` — the daemon refuses to start on a typo rather
  than half-working.

### 3. Connectivity is inferred, not observed

The XMPP library exposes no offline event (the stream worker swallows
suspend events), so the daemon models connectivity itself:

- `Online` event ⇒ online;
- send failure (not-connected / enqueue timeout) ⇒ offline;
- ANY inbound event while marked offline ⇒ proof of life ⇒ rescan `out/`.

While offline the daemon does not process `out/` at all (nothing can be
sent); the watcher keeps running so arrivals are logged, not dropped
silently.

Reconnect is the library's job: exponential backoff (1 s doubling, capped
at 30 s), never gives up. Process-level liveness is systemd's
(`Restart=on-failure`).

### 4. The watcher must match *moves*, not creates

The outbound contract is "move a complete file into `out/`" (atomicity via
rename). The inotify backend maps `IN_MOVED_TO` to
`Modify(Name(RenameMode::To|Both))` — **not** `Create`. A matcher that
only watches for creates misses every protocol-legal producer. The daemon
matches `Create(_) | Modify(Name(To | Both))`, filtered to `out/`, and
*also* rescans on every `Online` (files queued while offline must still be
picked up).

Lesson baked into the tests: smoke tests must exercise the real protocol
contract (rename-in), not a convenient approximation (create-in-place).

### 5. Handler lifetime is decoupled from the daemon's

The daemon spawns handlers in their own process group (`process_group(0)`)
and, on `handler_timeout_secs` expiry, `killpg`s the whole group — killing
only the leader would orphan the agent's grandchildren (burning tokens
with a dead reply path).

The timeout is a *safety net*, not a budget: real long-running work is
expected to detach (`setsid`) from the handler, which makes it immune to
both the kill and a daemon restart. The example handler implements exactly
this two-stage pattern: stage 1 exits in under a second (validation, ack,
dispatch); stage 2 holds a single-flight lock and runs the agent to
completion with no ceiling.

Related operational lesson: a systemd *user* manager under linger starts
the daemon with a minimal PATH — anything it spawns must not assume the
interactive login PATH. The example handler sets PATH explicitly at the
top.

### 6. Inbound replays are filtered in the gateway, statelessly

Some XMPP servers re-deliver their whole undelivered inbox on every
session establishment (same stanza ids, shuffled order). Without a filter,
every daemon restart re-triggers the agent on stale messages.

The gateway filter (`src/dedup.rs`) keeps exactly two in-memory facts per
run — daemon start time, and the last delivered message's id + time — and
drops a message if it is stamped before startup, repeats the last id, or
is stamped strictly older than the watermark. Drops never move the
watermark (a replay storm cannot mask real messages); equal stamps
deliver.

Why stateless: a durable seen-id store would contradict decision 1 (the
gateway is a wire). The accepted imperfections — a genuinely new message
stamped older than the watermark can drop, and clock skew can flip
decisions — are considered corner cases, with known fixes (bounded
recent-id list, sliding forgiveness window) deliberately not implemented
until they bite.

### 7. Validate at our boundary; trust nothing downstream

Library parse-success is not library-safety. A domain-only JID
(`ai-agent` with no `@domain`) parses as a valid bare JID, but the login
path unwraps the node and panics — inside a spawned worker task, where
the panic does NOT kill the process (the daemon logs success while
half-dead). The daemon therefore validates JIDs (node required) before
handing anything to the library, and operational debugging should check
the journal for worker panics whenever the daemon "hangs but looks
alive".

### 8. Delivery semantics: at-least-once with honest loss

- Outgoing: a file that times out mid-send stays in `out/` and retries —
  so a message can occasionally arrive twice. Duplicates over loss.
- Incoming: no retry machinery at all. The server's inbox holds
  undelivered messages while the daemon is down; they arrive at startup
  but are stamped pre-startup and dropped. Re-send is the recovery path.
- The `Date:` header on inbound files carries the message's XEP-0203
  `<delay/>` stamp when the server provides one (else receipt time), so
  surviving files tell the truth about their age.

## Provenance

The project is a from-scratch Rust rewrite inspired by
[xmppcd](https://github.com/stanson/xmppcd), the 2010 C daemon (libstrophe
+ inotify). Behavioral parity decisions were made against the original
C source; several of its quirks are deliberately preserved (see the
protocol doc) and several deliberately fixed (whole-file reads instead of
a 4095-byte truncation; no stray trailing newline on bodies; real JID
validation; empty strings instead of `(null)` artifacts).