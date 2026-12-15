//! The daemon loop: XMPP event handling, the spool watcher, and the
//! inbound push hook.
//!
//! Architecture:
//! - A single task owns the xmpp `Agent` and multiplexes over
//!   `wait_for_events()`, `out/` watcher notifications, and shutdown
//!   signals.
//! - A `notify` watcher task forwards `out/` arrival events (create OR
//!   move-in — event-mapping fix) through an unbounded channel; a
//!   scan of `out/` also runs on every `Online` event, which is how files
//!   queued while offline get picked up.
//! - Outbound semantics: `out/` is processed ONLY while online; on
//!   send success the file is UNLINKED (`sent/` is retired); on failure it
//!   stays in `out/` with a 15s retry cooldown. While offline the daemon
//!   does not check the directory at all.
//! - Connectivity model: the xmpp agent exposes no offline event
//!   (`StreamEvent::Suspended` is swallowed in client/worker.rs;
//!   `bound_jid()` is never cleared), so connectivity is INFERRED:
//!   `Event::Online` ⇒ online; a send timeout or `NotConnected` error ⇒
//!   offline (the agent keeps reconnecting and fires `Online` again); any
//!   inbound event while marked offline ⇒ proof the stream is alive.
//! - Inbound push hook: after writing `in/<id>`, the daemon launches
//!   `<on_message program> <path>` and deletes the file ON HANDLER EXIT
//!   (not at launch — that races the handler's open()). The handler is
//!   killed if it outlives `handler_timeout_secs` (safety net only).
//! - Inbound dedup: a STATELESS in-memory filter (daemon-startup
//!   cutoff + last-delivered watermark, src/dedup.rs) drops server
//!   replays and pre-startup messages before they reach `in/`. Nothing
//!   is persisted; messages sent while the daemon was not running are
//!   never delivered (lost by design — no ack means re-send).
//! - `agent.send_stanza()` waits for the stanza to reach the `Sent` stage
//!   (written to the transmit buffer), so during an outage a send blocks
//!   for up to [`SEND_ENQUEUE_TIMEOUT`]. Sends are raceable against a
//!   shared [`Shutdown`] flag so signals are never delayed by them.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use chrono::{DateTime, Utc};
use notify::event::{ModifyKind, RenameMode};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::sync::Notify;
use xmpp::parsers::message::{Id, Message, MessageType};
use xmpp::parsers::presence::{Presence, Type as PresenceType};
use xmpp::{Agent, Event};

use crate::config::Config;
use crate::dedup::InboundFilter;
use crate::spool::{self, Disposition};
use crate::xmpp_client;

/// Upper bound on how long we wait for a stanza to be *written to the
/// transmit buffer* (reach the `Sent` stage). If the server is unreachable
/// the stanza sits in the transmit queue and this times out; the
/// file stays in `out/` for a later retry, and the timeout doubles as the
/// "we are in an outage" signal (connectivity model).
const SEND_ENQUEUE_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on graceful XMPP shutdown. `agent.disconnect()` can hang
/// forever while the stream is in `Connecting` state (the stream worker
/// only advances when a connection arrives), so we bound it and exit
/// anyway; the server just sees an abrupt TCP close.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

/// After a failed send, leave the file in `out/` and wait this long
/// before retrying it.
const RETRY_COOLDOWN: Duration = Duration::from_secs(15);

/// Max consecutive READ failures of one `out/` file before it is
/// discarded. Sends that fail stay retryable forever (transient — the
/// connection may come back), but a file we cannot even read is
/// permanently unsendable in practice (non-UTF-8 bytes, permission
/// denied, …); without a bound those files are retried every 15 s for
/// the life of the daemon, logging an error each time.
const MAX_READ_FAILURES: u32 = 3;

/// Legacy-compatible date format for the spool `Date:` header (legacy
/// used localtime with strftime "%a, %d %b %Y %H:%M:%S %z").
const DATE_FMT: &str = "%a, %d %b %Y %H:%M:%S %z";

/// Outcome of processing one `out/` file, for the event loop's online
/// bookkeeping (connectivity model).
enum SendResult {
    /// File handled: sent+unlinked, discarded, or left to cool down.
    Done,
    /// The connection went down mid-send; stop processing `out/` until
    /// the agent reports `Online` again.
    ConnectionDown,
    /// Shutdown interrupted an in-flight send; the main loop should exit.
    Interrupted,
}

/// Outcome of one outbound send attempt (connectivity model).
#[derive(Debug)]
enum DeliveryOutcome {
    /// The stanza reached the `Sent` stage (written to the transmit
    /// buffer): the connection was alive and the file can be unlinked.
    Sent,
    /// The send failed with an I/O error. `NotConnected` means the stream
    /// died fatally before the stanza went out — treat as offline.
    Failed(io::Error),
    /// The send did not reach `Sent` within the timeout: the stream is
    /// stuck in an outage (stanzas queue during outages) — treat as
    /// offline; the agent's reconnector will fire `Online` again.
    TimedOut,
    /// Shutdown interrupted the wait; the file stays in `out/`.
    Interrupted,
}

/// Await a send future bounded by `timeout`, racing a shared shutdown.
/// Split out of [`send_spool_file`] so the outcome handling is
/// unit-testable with stub futures — no live agent or server needed
/// (AGENTS.md rule; test plan: "mocked/stubbed send").
async fn await_delivery<F, T>(send: F, shutdown: &Shutdown, timeout: Duration) -> DeliveryOutcome
where
    F: Future<Output = Result<T, io::Error>>,
{
    tokio::pin!(send);
    tokio::select! {
        res = tokio::time::timeout(timeout, &mut send) => match res {
            Ok(Ok(_)) => DeliveryOutcome::Sent,
            Ok(Err(e)) => DeliveryOutcome::Failed(e),
            Err(_) => DeliveryOutcome::TimedOut,
        },
        _ = shutdown.wait() => DeliveryOutcome::Interrupted,
    }
}

/// Shared shutdown flag. The signal task triggers it and wakes any in-flight
/// send, so a blocked send (up to [`SEND_ENQUEUE_TIMEOUT`]) cannot delay
/// termination. (If the signal lands in the tiny window between a send's
/// entry check and its first poll of [`Shutdown::wait`], the wakeup is
/// missed and the send runs to its timeout — still bounded, and the main
/// loop exits via the latching channel regardless.)
#[derive(Default)]
struct Shutdown {
    notify: Notify,
    triggered: AtomicBool,
}

impl Shutdown {
    fn trigger(&self) {
        self.triggered.store(true, Ordering::Relaxed);
        self.notify.notify_waiters();
    }

    fn is_triggered(&self) -> bool {
        self.triggered.load(Ordering::Relaxed)
    }

    async fn wait(&self) {
        self.notify.notified().await;
    }
}

pub async fn run(cfg: &Config) -> anyhow::Result<()> {
    // Defense-in-depth for non-systemd runs: the supported deployment is
    // an unprivileged systemd USER unit. Running as root makes the
    // `/run/xmpplg` fallback spool a potential local-tampering vector
    // (forged `in/` files run the on_message handler). Warn loudly
    // rather than refuse — some admins do run it system-wide on purpose.
    #[cfg(unix)]
    {
        // SAFETY: geteuid() is a pure query with no preconditions.
        if unsafe { libc::geteuid() } == 0 {
            tracing::warn!(
                "xmpplg is running as ROOT — prefer the systemd user unit; \
                 a root-created spool outside $XDG_RUNTIME_DIR may expose \
                 message bodies to other local users"
            );
        }
    }

    let account_dir = cfg.account_spool_dir();
    spool::ensure_spool_dirs(&account_dir)?;

    let mut agent = xmpp_client::build_agent(cfg)?;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let watcher = start_out_watcher(&account_dir.join("out"), tx)?;

    // Signal handling lives in its own task: while the main loop is inside a
    // spool-send handler it is not polling select! branches, so in-loop
    // signal branches would not fire. The task triggers `shutdown` (waking
    // in-flight sends) and sends on a latching channel the main loop cannot
    // miss.
    let shutdown = Arc::new(Shutdown::default());
    let (sd_tx, mut sd_rx) = mpsc::channel(1);
    // Signal registration happens synchronously here: if it fails, the
    // daemon cannot be shut down gracefully via the latching channel,
    // which is a startup error, not something to log-and-ignore.
    let _signal_task = spawn_signal_task(Arc::clone(&shutdown), sd_tx)?;

    tracing::info!(
        spool = %account_dir.display(),
        "xmpplg running (connect/reconnect handled by xmpp agent)"
    );

    // Inbound dedup is STATELESS — process-lifetime memory only,
    // never persisted, never recovered after a restart. The startup
    // cutoff is what makes "messages sent while the daemon was not
    // running are never delivered" true (no ack back ⇒ re-send; no
    // "maybe later" ambiguity). The watermark tracks the last delivered
    // message (id + time) so in-run reconnect replays — the server
    // re-delivering its inbox — are dropped with a clear logic path.
    // See src/dedup.rs.
    let mut inbound = InboundFilter::new(Utc::now());

    // Connectivity model (see module docs): `online` gates ALL out/
    // processing; while offline the directory is not checked at all and
    // files wait for the scan on the next `Online`.
    let mut online = false;
    // Per-file retry cooldown after a failed send (15s).
    let mut cooldown: HashMap<PathBuf, Instant> = HashMap::new();
    // Consecutive read failures per `out/` file; discarded past
    // MAX_READ_FAILURES (see the constant).
    let mut read_failures: HashMap<PathBuf, u32> = HashMap::new();

    loop {
        tokio::select! {
            events = agent.wait_for_events() => {
                for event in events {
                    // Proof-of-life: any inbound event other than Online /
                    // Disconnected means the stream is alive, even if a
                    // send had marked us offline (e.g. a stalled-but-live
                    // connection). Recovers from false-positive offline.
                    if !online && !matches!(event, Event::Online | Event::Disconnected(_)) {
                        online = true;
                        tracing::info!(
                            "inbound event while marked offline; connection alive, rescanning out/"
                        );
                        scan_out(
                            cfg,
                            &mut agent,
                            &shutdown,
                            &mut online,
                            &mut cooldown,
                            &mut read_failures,
                        )
                        .await;
                    }
                    match event {
                        Event::Online => {
                            online = true;
                            tracing::info!("online; scanning out/");
                            scan_out(
                                cfg,
                                &mut agent,
                                &shutdown,
                                &mut online,
                                &mut cooldown,
                                &mut read_failures,
                            )
                            .await;
                        }
                        Event::Message(msg) => handle_incoming(cfg, &mut inbound, msg),
                        Event::Presence(pres) => reply_to_presence(&mut agent, pres).await,
                        Event::Disconnected(err) => {
                            // Explicit disconnect: flip offline NOW instead
                            // of waiting for the next send to fail and infer
                            // it (otherwise arrivals during the outage eat a
                            // doomed 10s send-timeout each).
                            online = false;
                            tracing::warn!(
                                "disconnected: {err}; out/ processing paused until Online"
                            );
                        }
                        other => tracing::debug!("ignoring event: {other:?}"),
                    }
                }
            }
            path = rx.recv() => {
                match path {
                    Some(path) => {
                        // Prune bookkeeping for files gone since the last
                        // scan (the watcher-driven path runs between Online
                        // events, where scan_out's retain would not).
                        cooldown.retain(|p, _| p.exists());
                        read_failures.retain(|p, _| p.exists());
                        if !online {
                            // While offline we do not process out/ at
                            // all — nothing can be sent. The watcher is
                            // push-based (no polling cost); the file waits
                            // for the scan on the next Online.
                            tracing::info!(
                                path = %path.display(),
                                "out/ file arrived while offline; will be sent when online"
                            );
                        } else {
                            match send_spool_file(
                                &mut agent,
                                &path,
                                &shutdown,
                                &mut cooldown,
                                &mut read_failures,
                            )
                            .await
                            {
                                SendResult::Done => {}
                                SendResult::ConnectionDown => {
                                    online = false;
                                    tracing::info!(
                                        "connection down; out/ processing paused until Online"
                                    );
                                }
                                SendResult::Interrupted => break,
                            }
                        }
                    }
                    // The watcher task is gone; nothing will feed us anymore.
                    None => {
                        tracing::error!("spool watcher channel closed; exiting");
                        break;
                    }
                }
            }
            _ = sd_rx.recv() => {
                // Signal task fired (latching channel — cannot be missed).
                break;
            }
        }
    }

    drop(watcher);
    match tokio::time::timeout(SHUTDOWN_TIMEOUT, agent.disconnect()).await {
        Ok(Ok(())) => tracing::info!("xmpp stream closed gracefully"),
        Ok(Err(e)) => tracing::warn!("xmpp disconnect error: {e}"),
        Err(_) => tracing::warn!("xmpp disconnect timed out (server unreachable?); exiting anyway"),
    }
    // Best-effort spool cleanup on exit, mirroring what systemd's
    // RuntimeDirectory= does when the unit stops (the /run tree is
    // removed). Queued-but-unprocessed files are lost BY DESIGN:
    // lose-on-restart is accepted.
    cleanup_spool(&account_dir);
    Ok(())
}

/// Register SIGINT/SIGTERM handlers and spawn the signal-handling task:
/// on either signal, trigger `shutdown` (waking in-flight sends) and send
/// on the latching `tx` so the main loop exits even while a send handler
/// is running. Registration failures propagate — without them the daemon
/// could never be shut down gracefully, which must abort startup rather
/// than log-and-ignore.
fn spawn_signal_task(
    shutdown: Arc<Shutdown>,
    tx: mpsc::Sender<()>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .context("installing SIGINT handler")?;
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("installing SIGTERM handler")?;
    Ok(tokio::spawn(async move {
        tokio::select! {
            _ = sigint.recv() => tracing::info!("SIGINT received, shutting down"),
            _ = sigterm.recv() => tracing::info!("SIGTERM received, shutting down"),
        }
        shutdown.trigger();
        let _ = tx.send(()).await;
    }))
}

/// Whether a notify event represents a file *arriving* in `out/`.
///
/// Inotify maps `IN_MOVED_TO` — the protocol's atomic "move in"
/// contract — to `Modify(Name(RenameMode::To))`, NOT to `Create`;
/// matching only `Create` missed every `xmpplg-send` delivery. `Both` fires
/// when notify knows both the source and the destination watch; for our
/// single-directory watch only `To` fires, but matching both is harmless.
/// In-place creates (`Create`) are tolerated too.
///
/// `IN_CLOSE_WRITE`/`IN_CLOSE_NOWRITE`/`IN_MODIFY` are file-inode events
/// that a *directory* watch never receives, and our producer closes the
/// file before the rename anyway — `MOVED_TO` is the atomic arrival
/// signal (Step 4b decision).
fn is_out_arrival(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::Create(_)
            | EventKind::Modify(ModifyKind::Name(RenameMode::To | RenameMode::Both))
    )
}

/// Watch `spool/out` for files arriving — created in place OR moved in
/// (the move-in contract and its event mapping). Events for paths
/// outside `out/` (a
/// `RenameMode::Both` event carries source AND destination paths) are
/// filtered out here.
fn start_out_watcher(
    out_dir: &Path,
    tx: UnboundedSender<PathBuf>,
) -> anyhow::Result<RecommendedWatcher> {
    let watch_path = out_dir.to_path_buf();
    let mut watcher =
        notify::recommended_watcher(move |res: notify::Result<notify::Event>| match res {
            Ok(event) => {
                if is_out_arrival(&event.kind) {
                    for path in event.paths {
                        if path.parent() == Some(watch_path.as_path()) && tx.send(path).is_err() {
                            break;
                        }
                    }
                }
            }
            Err(e) => tracing::error!("spool watcher error: {e}"),
        })
        .context("creating spool file watcher")?;
    watcher
        .watch(out_dir, RecursiveMode::NonRecursive)
        .with_context(|| format!("watching {}", out_dir.display()))?;
    Ok(watcher)
}

/// Send every regular file currently in `out/` (the scan-on-`Online`,
/// legacy `spool_scan` parity and the mechanism that picks up files
/// queued while offline). Sorted for deterministic ordering. Stops
/// early on shutdown or if the connection drops mid-scan.
async fn scan_out(
    cfg: &Config,
    agent: &mut Agent,
    shutdown: &Shutdown,
    online: &mut bool,
    cooldown: &mut HashMap<PathBuf, Instant>,
    read_failures: &mut HashMap<PathBuf, u32>,
) {
    let out = cfg.account_spool_dir().join("out");
    // Drop bookkeeping for files that are gone (sent, discarded, or
    // removed by hand).
    cooldown.retain(|p, _| p.exists());
    read_failures.retain(|p, _| p.exists());

    // Directory enumeration is blocking IO; keep it off the runtime
    // worker threads.
    let scanned = tokio::task::spawn_blocking(move || {
        let mut paths: Vec<PathBuf> = match std::fs::read_dir(&out) {
            Ok(rd) => rd
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| p.is_file())
                .collect(),
            Err(e) => {
                tracing::error!("can't read {}: {e}", out.display());
                return Vec::new();
            }
        };
        paths.sort();
        paths
    })
    .await;
    let paths = match scanned {
        Ok(paths) => paths,
        Err(e) => {
            tracing::error!("out/ scan task failed: {e}");
            return;
        }
    };
    for path in paths {
        if shutdown.is_triggered() {
            return;
        }
        match send_spool_file(agent, &path, shutdown, cooldown, read_failures).await {
            SendResult::Done => {}
            SendResult::ConnectionDown => {
                *online = false;
                return;
            }
            SendResult::Interrupted => return,
        }
    }
}

/// Process one `out/` file per the outbound semantics:
/// - valid file: send; on success UNLINK (`sent/` is retired);
/// - unsendable (no recipient / empty body / invalid JID): unlink + warn
///   (legacy retired these to `sent/`; they can never succeed, and steady
///   state requires `out/` to drain);
/// - unreadable: leave in `out/` + retry cooldown (transient; legacy kept
///   such files for the next scan);
/// - send failed or timed out: leave in `out/` + [`RETRY_COOLDOWN`]; a
///   timeout or fatal disconnect also flips the daemon offline until the
///   agent reports `Online` again (connectivity model).
///
/// Files in their retry cooldown are skipped. Returns [`SendResult`] for
/// the caller's online bookkeeping.
async fn send_spool_file(
    agent: &mut Agent,
    path: &Path,
    shutdown: &Shutdown,
    cooldown: &mut HashMap<PathBuf, Instant>,
    read_failures: &mut HashMap<PathBuf, u32>,
) -> SendResult {
    if shutdown.is_triggered() {
        return SendResult::Interrupted;
    }
    let now = Instant::now();
    if cooldown.get(path).is_some_and(|&until| now < until) {
        tracing::debug!(file = %path.display(), "in retry cooldown; skipping");
        return SendResult::Done;
    }
    tracing::info!(file = %path.display(), "found spool file");

    let content = match read_out_content(path).await {
        Ok(c) => {
            // A successful read resets the consecutive-failure counter.
            read_failures.remove(path);
            c
        }
        Err(e) => {
            let n = {
                let n = read_failures.entry(path.to_path_buf()).or_insert(0);
                *n += 1;
                *n
            };
            tracing::error!(
                file = %path.display(),
                attempt = n,
                max = MAX_READ_FAILURES,
                "can't read {}; will retry", e
            );
            if n >= MAX_READ_FAILURES {
                // Permanent failure in practice (bad encoding, permissions,
                // …): stop retrying forever — discard like an unsendable
                // file so out/ drains back to empty.
                tracing::error!(
                    file = %path.display(),
                    "unreadable after {n} attempts; discarding"
                );
                unlink(path);
                read_failures.remove(path);
                cooldown.remove(path);
            } else {
                cooldown.insert(path.to_path_buf(), now + RETRY_COOLDOWN);
            }
            return SendResult::Done;
        }
    };

    match spool::classify(&content) {
        Disposition::Discard(reason) => {
            tracing::warn!(
                file = %path.display(),
                reason = ?reason,
                "unsendable file; unlinking (legacy moved such files to sent/)"
            );
            unlink(path);
            cooldown.remove(path);
            SendResult::Done
        }
        Disposition::Send { to, body } => {
            let mut msg = Message::chat(to);
            msg.id = Some(Id(spool::timestamp_id()));
            msg.bodies.insert(xmpp::parsers::message::Lang::new(), body);

            match await_delivery(agent.send_stanza(msg), shutdown, SEND_ENQUEUE_TIMEOUT).await {
                DeliveryOutcome::Sent => {
                    tracing::info!(file = %path.display(), "message sent; unlinking");
                    unlink(path);
                    cooldown.remove(path);
                    SendResult::Done
                }
                DeliveryOutcome::Failed(e) => {
                    tracing::warn!(file = %path.display(), "send failed: {e}");
                    cooldown.insert(path.to_path_buf(), Instant::now() + RETRY_COOLDOWN);
                    if e.kind() == io::ErrorKind::NotConnected {
                        // Stream died fatally before the stanza went out —
                        // the agent reconnects; next Online rescans.
                        SendResult::ConnectionDown
                    } else {
                        SendResult::Done
                    }
                }
                DeliveryOutcome::TimedOut => {
                    // The stanza may still be sitting in the transmit queue
                    // and get delivered after a reconnect; we leave the file
                    // in out/ anyway (duplicate-on-retry beats silent loss).
                    // The timeout also means the stream is in an outage
                    // (connectivity model).
                    tracing::warn!(
                        file = %path.display(),
                        "send not confirmed within {}s; leaving file in out/ for retry",
                        SEND_ENQUEUE_TIMEOUT.as_secs()
                    );
                    cooldown.insert(path.to_path_buf(), Instant::now() + RETRY_COOLDOWN);
                    SendResult::ConnectionDown
                }
                DeliveryOutcome::Interrupted => {
                    tracing::warn!(
                        file = %path.display(),
                        "send interrupted by shutdown; leaving file in out/"
                    );
                    SendResult::Interrupted
                }
            }
        }
    }
}

/// Read one `out/` file's content OFF the runtime worker threads.
/// Cancellation mid-read (shutdown) leaves the blocking task running to
/// completion — harmless: reads have no side effects.
async fn read_out_content(path: &Path) -> io::Result<String> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::read_to_string(&path))
        .await
        .map_err(|e| io::Error::other(format!("read task failed: {e}")))
        .and_then(|r| r)
}

/// Unlink a handled `out/` file (`sent/` is retired). Best-effort:
/// a failure here is logged, not propagated.
fn unlink(path: &Path) {
    if let Err(e) = std::fs::remove_file(path) {
        tracing::error!("can't unlink {}: {e}", path.display());
    }
}

/// Extract the message's XEP-0203 delay stamp: the time the server
/// (or an intermediary) stored the message — the only age signal a
/// received stanza carries. Returns `None` for unstamped messages (most
/// live chat), which therefore cannot be aged, only id-checked (dedup.rs).
///
/// Scans the raw payloads directly rather than using xmpp's
/// `message_time_info`, whose error path unwraps `message.from` and
/// would panic on a malformed delay in a from-less stanza.
fn delay_stamp(msg: &Message) -> Option<DateTime<Utc>> {
    for payload in &msg.payloads {
        if payload.is("delay", xmpp::parsers::ns::DELAY) {
            if let Ok(delay) = xmpp::parsers::delay::Delay::try_from(payload.clone()) {
                return Some(delay.stamp.0.with_timezone(&Utc));
            }
        }
    }
    None
}

/// Write a received message into `in/` (legacy `message_handler`
/// parity): error-type messages and bodyless messages are ignored. If an
/// `on_message` handler is configured, the message file is handed to it
/// (push hook): the daemon deletes the file when the handler exits.
///
/// Before anything touches the spool, [`InboundFilter`] decides
/// deliver-vs-drop (startup cutoff + last-delivered watermark). A dropped
/// message produces no file and no handler run. When the message carries
/// a delay stamp, that stamp — not the receipt time — becomes the `Date:`
/// header value, so the spool file tells the truth about the message's
/// age (the receipt-time header was found useless for that).
fn handle_incoming(cfg: &Config, filter: &mut InboundFilter, msg: Message) {
    if msg.type_ == MessageType::Error {
        return;
    }
    let Some((_lang, body)) = msg.get_best_body_cloned(Vec::new()) else {
        return;
    };

    // Legacy printed glibc's "(null)" for absent from/id; we write empty
    // strings instead.
    let from = msg
        .from
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();

    // Sender allow-list (`account.allow_from`): enforced HERE, before the
    // spool write and the dedup filter, so a disallowed sender produces
    // no file and never runs the handler. Without an allow-list ANY XMPP
    // sender can drive the configured agent as this user — the config
    // docs and the example handler both push users to set one.
    if let Some(allowed) = &cfg.account.allow_from {
        // Compare on the bare JID: live chat often carries a resource
        // (user@server/mobile); the allow-list names bare JIDs.
        let bare = from.split('/').next().unwrap_or_default();
        if !allowed.iter().any(|a| a.eq_ignore_ascii_case(bare)) {
            tracing::info!(
                from = %from,
                "dropping inbound message: sender not in account.allow_from"
            );
            return;
        }
    }
    // MessageType has no Display impl (xmpp-parsers macro gap); spell
    // the wire values out.
    let msg_type = match msg.type_ {
        MessageType::Chat => "chat",
        MessageType::Error => "error",
        MessageType::Groupchat => "groupchat",
        MessageType::Headline => "headline",
        MessageType::Normal => "normal",
    };
    let msg_id = msg.id.as_ref().map(|id| id.0.clone()).unwrap_or_default();

    // Inbound dedup BEFORE the spool write — a dropped replay must
    // produce no file and no handler run.
    let stamp = delay_stamp(&msg);
    let received = Utc::now();
    // Dedup identity is (sender, stanza id): stanza ids are NOT globally
    // unique (simple numeric ids recur across senders), so the bare JID
    // participates — see src/dedup.rs.
    let from_bare = from.split('/').next().unwrap_or_default();
    if let Some(reason) = filter.check(
        Some(from_bare),
        msg.id.as_ref().map(|id| id.0.as_str()),
        stamp,
        received,
    ) {
        tracing::info!(
            from = %from,
            msg_id = %msg_id,
            reason = ?reason,
            "dropping inbound message (inbound filter)"
        );
        return;
    }
    // Legacy used localtime with strftime "%a, %d %b %Y %H:%M:%S %z"
    // (DATE_FMT); prefer the server-stamped send time when the
    // message carries one, else receipt time as before.
    let date = stamp
        .unwrap_or(received)
        .with_timezone(&chrono::Local)
        .format(DATE_FMT)
        .to_string();

    match spool::write_in_message(
        &cfg.account_spool_dir(),
        &from,
        msg_type,
        &msg_id,
        &body,
        &date,
    ) {
        Ok(path) => {
            tracing::info!(
                path = %path.display(),
                from = %from,
                msg_type,
                "incoming message written to spool"
            );
            if let Some(program) = &cfg.account.on_message {
                // Fire-and-forget: the task deletes the file when the
                // handler exits. If the daemon shuts down first, systemd's
                // cgroup cleanup (and cleanup_spool) handles stragglers —
                // losing in-flight handlers is accepted.
                spawn_inbound_handler(
                    program,
                    path,
                    Duration::from_secs(cfg.account.handler_timeout_secs),
                );
            }
        }
        Err(e) => tracing::error!("can't write incoming message to spool: {e:#}"),
    }
}

/// Inbound push hook: launch `<on_message program> <message-file-path>`
/// and DELETE the message file when the handler exits — NOT at launch,
/// which would race the handler's open() (ENOENT). The handler's WHOLE
/// PROCESS GROUP is killed if it outlives `timeout` (a safety net only:
/// real runtimes are single-digit seconds; on expiry: killpg, delete,
/// warn). Killing only the handler process would orphan descendants
/// (e.g. a long-running agent grandchild) that keep burning resources
/// while their output is never delivered again. No complex
/// edge-case handling — messages can be re-sent if needed. The
/// handler runs AS THE DAEMON USER (deployment note in README, Step 6).
///
/// Returns the task handle (ignored by the daemon; awaited by tests).
fn spawn_inbound_handler(
    program: &Path,
    path: PathBuf,
    timeout: Duration,
) -> tokio::task::JoinHandle<()> {
    let program = program.to_path_buf();
    tokio::spawn(async move {
        let mut cmd = tokio::process::Command::new(&program);
        cmd.arg(&path);
        // Put the handler in its OWN process group (pgid = handler
        // pid) so the timeout path can killpg the whole group. Handlers
        // that detach their own long-running work (setsid) are immune —
        // deliberate: only handlers that die with the timeout get their
        // descendants reaped with them.
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(e) => {
                // Loud, visible misconfiguration: leave the file in place
                // rather than silently losing the message.
                tracing::error!(
                    program = %program.display(),
                    path = %path.display(),
                    "can't launch on_message handler: {e}; message file left in place"
                );
                return;
            }
        };
        match tokio::time::timeout(timeout, child.wait()).await {
            Ok(Ok(status)) if status.success() => {
                tracing::debug!(path = %path.display(), "on_message handler exited");
            }
            Ok(Ok(status)) => {
                tracing::warn!(
                    path = %path.display(),
                    exit = %status,
                    "on_message handler exited non-zero; deleting message file anyway"
                );
            }
            Ok(Err(e)) => {
                tracing::warn!(
                    path = %path.display(),
                    "can't wait for on_message handler: {e}"
                );
            }
            Err(_) => {
                tracing::warn!(
                    path = %path.display(),
                    timeout_secs = timeout.as_secs(),
                    "on_message handler timed out; killing process group"
                );
                // Kill the handler's entire process group, not just
                // the handler process — otherwise descendants orphan and
                // keep running after the message file is deleted.
                #[cfg(unix)]
                if let Some(pid) = child.id() {
                    // SAFETY: `pid` is the child's own pgid, established
                    // by process_group(0) at spawn. killpg targets only
                    // that group; errors (e.g. ESRCH if it already exited)
                    // are harmless here — we still reap below, and
                    // start_kill is the cross-platform fallback.
                    unsafe { libc::killpg(pid as libc::pid_t, libc::SIGKILL) };
                }
                let _ = child.start_kill();
                let _ = child.wait().await;
            }
        }
        // Delete ON HANDLER EXIT: the handler is done with the file
        // now. A daemon-side cleanup may have removed the directory first
        // — unlink-while-open is safe anyway (the inode survives until the
        // last fd closes), so a failed unlink here is debug-only.
        if let Err(e) = std::fs::remove_file(&path) {
            tracing::debug!(
                path = %path.display(),
                "can't delete processed message file: {e}"
            );
        }
    })
}

/// Auto-reply to presence subscribe/unsubscribe requests (legacy
/// `presence_handler` parity): `subscribe` → `subscribed`,
/// `unsubscribe` → `unsubscribed`, addressed to the requester. Everything
/// else (including error-type presence) is ignored.
async fn reply_to_presence(agent: &mut Agent, pres: Presence) {
    let reply_type = match pres.type_ {
        PresenceType::Subscribe => PresenceType::Subscribed,
        PresenceType::Unsubscribe => PresenceType::Unsubscribed,
        _ => return,
    };
    let Some(from) = pres.from else { return };

    let mut reply = Presence::new(reply_type);
    reply.to = Some(from);
    // Bounded like spool sends: during an outage this would otherwise wait
    // for delivery confirmation forever and stall the event loop. The reply
    // is fire-and-forget (legacy parity); the requester can re-subscribe.
    match tokio::time::timeout(SEND_ENQUEUE_TIMEOUT, agent.send_stanza(reply)).await {
        Ok(Ok(_)) => tracing::debug!("presence reply sent"),
        Ok(Err(e)) => tracing::warn!("can't send presence reply: {e}"),
        Err(_) => tracing::warn!(
            "presence reply not confirmed within {}s; dropped",
            SEND_ENQUEUE_TIMEOUT.as_secs()
        ),
    }
}

/// Best-effort spool cleanup on exit — under the per-user service
/// systemd/logind removes the whole $XDG_RUNTIME_DIR tree when the
/// user's last session ends, so this only matters for non-sessiond runs.
/// Queued-but-unprocessed files are lost BY DESIGN: lose-on-restart is
/// accepted. The spool ROOT is left alone (it may hold other
/// accounts later).
fn cleanup_spool(account_dir: &Path) {
    for sub in ["in", "out"] {
        let dir = account_dir.join(sub);
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for entry in rd.filter_map(|e| e.ok()) {
                if let Err(e) = std::fs::remove_file(entry.path()) {
                    tracing::debug!(
                        "spool cleanup: can't remove {}: {e}",
                        entry.path().display()
                    );
                }
            }
        }
        let _ = std::fs::remove_dir(&dir);
    }
    if let Err(e) = std::fs::remove_dir(account_dir) {
        tracing::debug!("spool cleanup: can't remove {}: {e}", account_dir.display());
    }
    tracing::debug!("spool cleanup done");
}

#[cfg(test)]
mod tests {
    use super::*;
    use xmpp::parsers::message::{Id, Lang};

    fn test_cfg(dir: &Path) -> Config {
        Config {
            spool: dir.to_path_buf(),
            account: crate::config::Account {
                name: "test".into(),
                jid: "bot@example.com".into(),
                server: "example.com".into(),
                port: 5222,
                password: "secret".into(),
                tls: crate::config::TlsMode::default(),
                on_message: None,
                handler_timeout_secs: 30,
                allow_from: None,
            },
        }
    }

    fn msg(from: &str, msg_type: MessageType, id: Option<&str>, body: Option<&str>) -> Message {
        let mut bodies = std::collections::BTreeMap::new();
        if let Some(b) = body {
            bodies.insert(Lang::new(), b.to_string());
        }
        Message {
            from: Some(from.parse().unwrap()),
            to: Some("bot@example.com".parse().unwrap()),
            id: id.map(|i| Id(i.into())),
            type_: msg_type,
            bodies,
            subjects: Default::default(),
            thread: None,
            payloads: vec![],
        }
    }

    /// A message carrying an XEP-0203 `<delay/>` payload: the
    /// only age signal the inbound filter can act on.
    fn msg_with_delay(
        from: &str,
        msg_type: MessageType,
        id: Option<&str>,
        body: Option<&str>,
        stamp: &str,
    ) -> Message {
        let mut m = msg(from, msg_type, id, body);
        m.payloads.push(
            format!("<delay xmlns='urn:xmpp:delay' stamp='{stamp}'/>")
                .parse()
                .unwrap(),
        );
        m
    }

    /// A filter for a daemon that started `minutes_ago` minutes ago.
    fn filter_started(minutes_ago: i64) -> InboundFilter {
        InboundFilter::new(Utc::now() - chrono::Duration::minutes(minutes_ago))
    }

    fn in_files(account_dir: &Path) -> Vec<String> {
        let mut v: Vec<_> = std::fs::read_dir(account_dir.join("in"))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }

    #[test]
    fn handle_incoming_writes_spool_file() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();

        let mut filter = filter_started(30);
        handle_incoming(
            &cfg,
            &mut filter,
            msg(
                "alice@example.com",
                MessageType::Chat,
                Some("42"),
                Some("hello"),
            ),
        );

        let files = in_files(&cfg.account_spool_dir());
        assert_eq!(files.len(), 1);
        let content =
            std::fs::read_to_string(cfg.account_spool_dir().join("in").join(&files[0])).unwrap();
        let mut lines = content.lines();
        assert_eq!(lines.next(), Some("From: alice@example.com"));
        assert!(lines.next().unwrap().starts_with("Date: "));
        assert_eq!(lines.next(), Some("Type: chat"));
        assert_eq!(lines.next(), Some("Id: 42"));
        assert_eq!(lines.next(), Some(""));
        assert_eq!(lines.next(), Some("hello"));
        assert_eq!(lines.next(), None);
    }

    #[test]
    fn handle_incoming_missing_id_writes_empty_header() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();

        let mut filter = filter_started(30);
        handle_incoming(
            &cfg,
            &mut filter,
            msg("alice@example.com", MessageType::Normal, None, Some("hi")),
        );

        let files = in_files(&cfg.account_spool_dir());
        assert_eq!(files.len(), 1);
        let content =
            std::fs::read_to_string(cfg.account_spool_dir().join("in").join(&files[0])).unwrap();
        // Legacy printed "(null)" here; we write an empty value.
        assert!(content.contains("\nId: \n"));
        assert!(content.contains("\nType: normal\n"));
    }

    #[test]
    fn handle_incoming_ignores_error_and_bodyless() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();

        let mut filter = filter_started(30);
        // Error-type messages are ignored (legacy parity).
        handle_incoming(
            &cfg,
            &mut filter,
            msg("alice@example.com", MessageType::Error, None, Some("boom")),
        );
        // Bodyless messages are ignored.
        handle_incoming(
            &cfg,
            &mut filter,
            msg("alice@example.com", MessageType::Chat, Some("7"), None),
        );

        assert!(in_files(&cfg.account_spool_dir()).is_empty());
    }

    #[test]
    fn handle_incoming_drops_message_predating_startup() {
        // Restart case: the daemon started 30 min ago; the server
        // replays a message stamped 1 hour ago. It must never reach
        // in/ — "messages sent while the daemon was not running are
        // never delivered" (lost by design).
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();
        let mut filter = filter_started(30);
        let stamp = (Utc::now() - chrono::Duration::hours(1)).to_rfc3339();

        handle_incoming(
            &cfg,
            &mut filter,
            msg_with_delay(
                "alice@example.com",
                MessageType::Chat,
                Some("42"),
                Some("hello from yesterday"),
                &stamp,
            ),
        );

        assert!(
            in_files(&cfg.account_spool_dir()).is_empty(),
            "pre-startup message must not reach in/"
        );
    }

    #[test]
    fn handle_incoming_delivers_fresh_stamped_message_with_stamp_date() {
        // A stamped message newer than daemon startup delivers, and
        // the spool Date: header carries the STAMP (the message's real
        // age), not the receipt time.
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();
        let mut filter = filter_started(30);
        let stamp_dt = Utc::now() - chrono::Duration::minutes(5);
        let stamp = stamp_dt.to_rfc3339();

        handle_incoming(
            &cfg,
            &mut filter,
            msg_with_delay(
                "alice@example.com",
                MessageType::Chat,
                Some("42"),
                Some("hello"),
                &stamp,
            ),
        );

        let files = in_files(&cfg.account_spool_dir());
        assert_eq!(files.len(), 1);
        let content =
            std::fs::read_to_string(cfg.account_spool_dir().join("in").join(&files[0])).unwrap();
        let expected_date = stamp_dt.with_timezone(&chrono::Local).format(DATE_FMT);
        assert!(
            content.contains(&format!("Date: {expected_date}\n")),
            "Date header must carry the delay stamp; content: {content}"
        );
    }

    #[test]
    fn handle_incoming_drops_replays_and_stales_but_delivers_fresh() {
        // In-run reconnect case: after delivering a message, the
        // watermark knows the last id/time. Replays of it (same id) and
        // of older messages (older stamp) drop; genuinely newer delivers.
        let dir = tempfile::tempdir().unwrap();
        let cfg = test_cfg(dir.path());
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();
        let mut filter = filter_started(30);
        let five_min_ago = (Utc::now() - chrono::Duration::minutes(5)).to_rfc3339();
        let ten_min_ago = (Utc::now() - chrono::Duration::minutes(10)).to_rfc3339();
        let one_min_ago = (Utc::now() - chrono::Duration::minutes(1)).to_rfc3339();

        // Deliver: id 42, stamped 5 min ago.
        handle_incoming(
            &cfg,
            &mut filter,
            msg_with_delay(
                "alice@example.com",
                MessageType::Chat,
                Some("42"),
                Some("first"),
                &five_min_ago,
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 1);

        // Replay: same id, older stamp → duplicate.
        handle_incoming(
            &cfg,
            &mut filter,
            msg_with_delay(
                "alice@example.com",
                MessageType::Chat,
                Some("42"),
                Some("first"),
                &ten_min_ago,
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 1);

        // Different id, stamped before the last delivery → stale.
        handle_incoming(
            &cfg,
            &mut filter,
            msg_with_delay(
                "alice@example.com",
                MessageType::Chat,
                Some("43"),
                Some("old replay"),
                &ten_min_ago,
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 1);

        // Genuinely newer → delivered.
        handle_incoming(
            &cfg,
            &mut filter,
            msg_with_delay(
                "alice@example.com",
                MessageType::Chat,
                Some("44"),
                Some("fresh"),
                &one_min_ago,
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 2);
    }

    #[test]
    fn handle_incoming_enforces_allow_from() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = test_cfg(dir.path());
        cfg.account.allow_from = Some(vec!["alice@example.com".into()]);
        spool::ensure_spool_dirs(&cfg.account_spool_dir()).unwrap();

        let mut filter = filter_started(30);
        // Allowed sender delivers...
        handle_incoming(
            &cfg,
            &mut filter,
            msg(
                "alice@example.com",
                MessageType::Chat,
                Some("1"),
                Some("hi"),
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 1);

        // ...a different sender produces no file and never reaches the
        // filter/handler path (fresh id proves it was the allow-list).
        handle_incoming(
            &cfg,
            &mut filter,
            msg(
                "eve@example.org",
                MessageType::Chat,
                Some("2"),
                Some("evil"),
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 1);

        // A resource-carrying JID of an allowed sender still matches
        // (comparison is on the bare JID, case-insensitive).
        handle_incoming(
            &cfg,
            &mut filter,
            msg(
                "ALICE@example.COM/mobile",
                MessageType::Chat,
                Some("3"),
                Some("hi again"),
            ),
        );
        assert_eq!(in_files(&cfg.account_spool_dir()).len(), 2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn handle_incoming_with_handler_deletes_file_on_exit() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = test_cfg(dir.path());
        let account_dir = cfg.account_spool_dir();
        spool::ensure_spool_dirs(&account_dir).unwrap();

        // Handler records the message path's content, then exits; the
        // daemon must delete the file afterwards.
        let marker = dir.path().join("seen.txt");
        let script = dir.path().join("handler.sh");
        std::fs::write(
            &script,
            format!("#!/bin/sh\ncat \"$1\" >> {}\n", marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        cfg.account.on_message = Some(script);

        let mut filter = filter_started(30);
        handle_incoming(
            &cfg,
            &mut filter,
            msg(
                "alice@example.com",
                MessageType::Chat,
                Some("1"),
                Some("ping"),
            ),
        );
        assert_eq!(in_files(&account_dir).len(), 1, "file written to in/");

        // Poll until the handler task has run and deleted the file.
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let remaining = std::fs::read_dir(account_dir.join("in"))
                .map(|mut d| d.next().is_some())
                .unwrap_or(false);
            if !remaining {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            in_files(&account_dir).is_empty(),
            "daemon must delete in/ file after handler exit"
        );
        let seen = std::fs::read_to_string(&marker).unwrap();
        assert!(
            seen.contains("From: alice@example.com"),
            "handler saw: {seen}"
        );
    }

    #[test]
    fn out_arrival_matches_create_and_moved_to() {
        use notify::event::{AccessKind, AccessMode, CreateKind, DataChange, RemoveKind};
        // The protocol's atomic "move in": inotify IN_MOVED_TO maps
        // to Modify(Name(To)) in notify 9 — NOT Create, the live bug this
        // whole fix exists for).
        assert!(is_out_arrival(&EventKind::Modify(ModifyKind::Name(
            RenameMode::To
        ))));
        // Both fires when notify knows both watches; harmless to accept.
        assert!(is_out_arrival(&EventKind::Modify(ModifyKind::Name(
            RenameMode::Both
        ))));
        // In-place creates are tolerated.
        assert!(is_out_arrival(&EventKind::Create(CreateKind::File)));
        assert!(is_out_arrival(&EventKind::Create(CreateKind::Any)));

        // Not arrivals:
        assert!(!is_out_arrival(&EventKind::Modify(ModifyKind::Name(
            RenameMode::From
        ))));
        assert!(!is_out_arrival(&EventKind::Modify(ModifyKind::Data(
            DataChange::Any
        ))));
        // Close/open events are file-inode events a directory watch never
        // receives anyway (Step 4b decision).
        assert!(!is_out_arrival(&EventKind::Access(AccessKind::Close(
            AccessMode::Write
        ))));
        assert!(!is_out_arrival(&EventKind::Remove(RemoveKind::File)));
    }

    #[tokio::test]
    async fn delivery_sent_on_ready_ok() {
        let shutdown = Shutdown::default();
        let outcome = await_delivery(
            async { Ok::<(), io::Error>(()) },
            &shutdown,
            Duration::from_secs(1),
        )
        .await;
        assert!(matches!(outcome, DeliveryOutcome::Sent));
    }

    #[tokio::test]
    async fn delivery_failed_on_io_error() {
        let shutdown = Shutdown::default();
        let outcome = await_delivery(
            async {
                Err::<(), _>(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "stream disconnected fatally",
                ))
            },
            &shutdown,
            Duration::from_secs(1),
        )
        .await;
        match outcome {
            DeliveryOutcome::Failed(e) => {
                assert_eq!(e.kind(), io::ErrorKind::NotConnected);
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn delivery_timed_out_on_stalled_send() {
        // A send that never resolves — the outage case (the stanza sits
        // in the transmit queue) — must be bounded by the timeout.
        let shutdown = Shutdown::default();
        let outcome = await_delivery(
            async {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok::<(), io::Error>(())
            },
            &shutdown,
            Duration::from_millis(50),
        )
        .await;
        assert!(matches!(outcome, DeliveryOutcome::TimedOut));
    }

    #[tokio::test]
    async fn delivery_interrupted_by_shutdown() {
        let shutdown = Arc::new(Shutdown::default());
        let s2 = Arc::clone(&shutdown);
        tokio::spawn(async move {
            // Sleep first so the select! below has registered its waiter
            // before the trigger fires.
            tokio::time::sleep(Duration::from_millis(20)).await;
            s2.trigger();
        });
        let outcome = await_delivery(
            async {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok::<(), io::Error>(())
            },
            &shutdown,
            Duration::from_secs(30),
        )
        .await;
        assert!(matches!(outcome, DeliveryOutcome::Interrupted));
    }

    #[cfg(unix)]
    mod handlers {
        use super::*;
        use std::sync::OnceLock;

        /// Handler programs are *static fixtures*: created once, behind a
        /// OnceLock, then exec'd many times — mirroring production, where
        /// `on_message` names a pre-installed program, never a file written
        /// at run time. Per-test variation comes only from the message file:
        /// each test owns a tempdir and the fixtures derive everything they
        /// touch from `$1`, so no per-test script writing (and no CLI
        /// substitution) is needed.
        ///
        /// This is also what kills the old flake: the previous design wrote
        /// a script per test and exec'd it immediately, and a just-written
        /// file can hit ETXTBSY ("Text file busy") under parallel load
        /// (~9% of write+exec pairs measured on kernel 7.0.0-44; 0% once
        /// the file is published before any exec). With fixtures created
        /// once and fsync'd before the OnceLock completes, no test ever
        /// execs a file another thread is still writing.
        struct Fixtures {
            _dir: tempfile::TempDir, // keeps the scripts alive for the run
            ok: PathBuf,             // copies $1 to $1.seen, exits 0
            fail: PathBuf,           // exits non-zero
            slow: PathBuf, // `exec sleep 30`; PID-is-sleep so start_kill hits it directly and no grandchild is orphaned
            group: PathBuf, // spawns `sleep 30` as a GRANDCHILD (same process group) and waits — for the killpg test
        }

        static FIXTURES: OnceLock<Fixtures> = OnceLock::new();

        fn fixtures() -> &'static Fixtures {
            FIXTURES.get_or_init(|| {
                let dir = tempfile::tempdir().unwrap();
                let write = |name: &str, body: &str| {
                    use std::io::Write;
                    use std::os::unix::fs::PermissionsExt;
                    let script = dir.path().join(name);
                    let mut f = std::fs::File::create(&script).unwrap();
                    f.write_all(body.as_bytes()).unwrap();
                    f.sync_all().unwrap();
                    drop(f);
                    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                    script
                };
                Fixtures {
                    ok: write("ok.sh", "#!/bin/sh\ncat \"$1\" > \"$1.seen\"\n"),
                    fail: write("fail.sh", "#!/bin/sh\nexit 3\n"),
                    slow: write("slow.sh", "#!/bin/sh\nexec sleep 30\n"),
                    group: write(
                        "group.sh",
                        "#!/bin/sh\nsleep 30 &\necho $! > \"$1.gc\"\nwait\n",
                    ),
                    _dir: dir,
                }
            })
        }

        #[tokio::test]
        async fn handler_runs_and_message_file_deleted_on_exit() {
            let dir = tempfile::tempdir().unwrap();
            let msg_file = dir.path().join("1234.500000");
            std::fs::write(&msg_file, "hello handler").unwrap();
            // ok.sh copies the message to "$1.seen" — unique per test
            // because each test owns its own message file.
            let marker = dir.path().join("1234.500000.seen");

            spawn_inbound_handler(&fixtures().ok, msg_file.clone(), Duration::from_secs(5))
                .await
                .unwrap();

            // The handler saw the file...
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), "hello handler");
            // ...and the daemon deleted it ON HANDLER EXIT.
            assert!(
                !msg_file.exists(),
                "message file must be deleted after handler exit"
            );
        }

        #[tokio::test]
        async fn handler_killed_on_timeout_and_file_deleted() {
            let dir = tempfile::tempdir().unwrap();
            let msg_file = dir.path().join("1234.500000");
            std::fs::write(&msg_file, "slow").unwrap();

            // Timeout is 100ms; the fixture sleeps 30s, so the test would
            // hang for 30s if the kill didn't work.
            let start = Instant::now();
            spawn_inbound_handler(
                &fixtures().slow,
                msg_file.clone(),
                Duration::from_millis(100),
            )
            .await
            .unwrap();
            assert!(start.elapsed() < Duration::from_secs(10));

            assert!(
                !msg_file.exists(),
                "message file must be deleted after kill"
            );
        }

        #[tokio::test]
        async fn handler_timeout_kills_whole_process_group() {
            // The timeout kill must take the handler's ENTIRE process
            // group with it. group.sh spawns `sleep 30` as a grandchild in
            // the same process group and records its pid next to the
            // message file; after the kill, that grandchild must be gone.
            // (Previously, start_kill killed only the sh leader and the
            // grandchild was orphaned — the exact bug this test pins.)
            let dir = tempfile::tempdir().unwrap();
            let msg_file = dir.path().join("1234.500000");
            std::fs::write(&msg_file, "slow group").unwrap();

            spawn_inbound_handler(
                &fixtures().group,
                msg_file.clone(),
                Duration::from_millis(300),
            )
            .await
            .unwrap();
            assert!(
                !msg_file.exists(),
                "message file must be deleted after kill"
            );

            let gc_pid: i32 = std::fs::read_to_string(dir.path().join("1234.500000.gc"))
                .expect("grandchild should have recorded its pid")
                .trim()
                .parse()
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if !Path::new(&format!("/proc/{gc_pid}")).exists() {
                    return; // grandchild reaped: process-group kill worked
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // Still alive → regression. Clean up so the suite isn't left
            // with a stray 30s sleeper, then fail loudly.
            unsafe { libc::kill(gc_pid, libc::SIGKILL) };
            panic!("grandchild pid {gc_pid} survived the handler kill — killpg regressed");
        }

        #[tokio::test]
        async fn handler_nonzero_exit_still_deletes_file() {
            // No complex edge-case handling — a failed handler still
            // gets its file deleted (messages can be re-sent if needed).
            let dir = tempfile::tempdir().unwrap();
            let msg_file = dir.path().join("1234.500000");
            std::fs::write(&msg_file, "x").unwrap();

            spawn_inbound_handler(&fixtures().fail, msg_file.clone(), Duration::from_secs(5))
                .await
                .unwrap();
            assert!(!msg_file.exists());
        }

        #[tokio::test]
        async fn handler_spawn_failure_leaves_file_in_place() {
            // A program that cannot be launched: loud error, file preserved
            // (visible misconfiguration, not silent loss).
            let dir = tempfile::tempdir().unwrap();
            let msg_file = dir.path().join("1234.500000");
            std::fs::write(&msg_file, "x").unwrap();

            spawn_inbound_handler(
                Path::new("/nonexistent/xmpplg-test-handler"),
                msg_file.clone(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert!(msg_file.exists());
        }
    }

    #[test]
    fn cleanup_spool_removes_files_and_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let account = dir.path().join("agent-1");
        spool::ensure_spool_dirs(&account).unwrap();
        std::fs::write(account.join("in").join("1.100000"), "x").unwrap();
        std::fs::write(account.join("out").join("2.200000"), "y").unwrap();

        cleanup_spool(&account);

        assert!(!account.join("in").exists());
        assert!(!account.join("out").exists());
        assert!(!account.exists());
        // The spool ROOT is left alone (systemd owns it under the unit).
        assert!(dir.path().exists());
    }
}
