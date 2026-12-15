#!/usr/bin/env bash
# Example `on_message` handler for xmpplg — bridges XMPP chat -> LLM
# coding agent -> XMPP reply. Agent-agnostic: the only agent-specific
# part is run_agent() below.
#
# Install: copy somewhere on your PATH (e.g. ~/.local/bin/), edit the
# CONFIG block, then point the daemon's config at it:
#   on_message = "/home/you/.local/bin/xmpp-in-handler"
# and `systemctl --user restart xmpplg`.
#
# The daemon invokes this script as:  xmpp-in-handler <message-file>
# where the message file is:
#   From: <jid>\nDate: ...\nType: chat\nId: ...\n\n<body>\n
# and the daemon DELETES the file when THIS script exits — so anything
# you need from it must be read before dispatching background work
# (hence the two-stage design below).
#
# Two-stage design:
#
#   stage 1 (this process — spawned by the daemon, exits in <1s):
#     from-check, handle "new", send the ack, hand the body to a worker
#     via a work file, dispatch the worker DETACHED, exit. The daemon's
#     handler timeout (and its killpg) can only ever see this
#     short-lived process.
#
#   stage 2 (worker — `xmpp-in-handler --worker <workfile>`,
#     setsid-detached): holds a flock for its whole life (SINGLE FLIGHT:
#     a second worker — e.g. from a reconnect replay storm — finds the
#     lock held and backs off with a "busy" ack instead of racing the
#     session state), runs the agent to completion with NO timeout
#     ceiling (agents may take many minutes), then hands the reply to
#     the daemon's out/ spool via xmpplg-send, with retries and a
#     dead-letter file if the reply can never be queued. Survives daemon
#     restarts and daemon kills: it is in its own session.
#
# State lives in $XDG_STATE_HOME/xmpplg-handler (default
# ~/.local/state/xmpplg-handler):
#   session-id        current agent session id ("new" rotates it)
#   xmpplg-handler.lock  single-flight lock (held by the worker)
#   dead-letter/      replies that could not be queued to out/ after
#                     retries
#   xmpplg-handler.log   all logging (handler + agent stderr)
set -u

# ---- CONFIG: edit these -------------------------------------------

# SECURITY — CRITICAL. This handler runs a FULL coding agent as this
# user: with your credentials, your files, and whatever that agent can
# reach. Setting FROM_ALLOWED is HIGHLY RECOMMENDED — restrict it to
# your own JID so only you can drive the agent; everything else is
# dropped. An EMPTY value accepts ANY sender: anyone who can send you
# an XMPP chat message gets the LLM to run for them as you, which is a
# significant security risk. Do not ship an empty FROM_ALLOWED unless
# you fully understand and accept that exposure.
#
# Defense in depth: the daemon itself can enforce a sender allow-list too
# (`allow_from = ["you@example.com"]` in ~/.config/xmpplg/config.toml) —
# disallowed senders are dropped BEFORE any spool file or handler run.
# Use both; the daemon-side list also protects handlers you haven't
# written yet.
FROM_ALLOWED="you@example.com"

# Where replies go. Empty (default) = reply to the JID each message
# came from. Set to a fixed JID to always reply there instead.
TO=""

# Session storage for agents that support it (passed as $1 to run_agent).
SESSION_DIR="$HOME/.agent/xmpp-sessions"

# Run the coding agent. Arguments: $1 = session id, $2 = message body.
# Print the reply on stdout; exit non-zero on failure. ANY agent with a
# CLI works — examples:
#   pi:      pi --session-dir "$SESSION_DIR" --session-id "$1" -p "$2"
#   claude:  claude --session-id "$1" -p "$2"
# (adapt flags to your agent; keep the reply on stdout)
run_agent() {
  local sid="$1" body="$2"
  pi --session-dir "$SESSION_DIR" --session-id "$sid" -p "$body"
}

# Pre-flight target: the agent command run_agent() relies on must exist
# even under systemd's minimal no-login PATH. Set to the binary
# name (e.g. "pi", "claude") or empty to skip the check.
AGENT_BIN="pi"

# ---- end of config -------------------------------------------------

# The systemd USER manager starts xmpplg at boot (linger) with a minimal
# PATH when no one is logged in — ~/.local/bin and ~/.<agent>/bin are
# normally added by the login session's profile, not by the user manager.
# The daemon (and hence this handler and its setsid-detached worker)
# inherits that minimal PATH, so the agent may not be found (exit 127).
# Put known agent locations on PATH explicitly; harmless when present.
export PATH="$HOME/.local/bin:$HOME/.pi/agent/bin:$PATH"

STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/xmpplg-handler"
SESSION_STATE="$STATE_DIR/session-id"
LOCKFILE="$STATE_DIR/xmpplg-handler.lock"
DEAD_DIR="$STATE_DIR/dead-letter"
LOG="$STATE_DIR/xmpplg-handler.log"
SEEN_FILE="$STATE_DIR/seen-ids"
SEEN_CAP=200

log() { printf '%s %s\n' "$(date -Is)" "$*" >> "$LOG"; }

# Server-replay defense: some XMPP servers re-deliver their whole
# undelivered inbox on EVERY session establishment — same stanza ids,
# shuffled order; observed in the field. Without this the daemon's every restart
# re-triggers the agent on stale messages and replayed "new" rotations
# churn the session. Remember the stanza ids already processed (capped
# list, newest last) and drop repeats before any work happens.
is_duplicate() { # $1 = stanza id; empty id => cannot tell, treat as fresh
  [ -n "$1" ] && grep -qxF -- "$1" "$SEEN_FILE" 2>/dev/null
}

mark_seen() { # $1 = stanza id; no-op on empty. flock-serialized: a
  # reconnect replay storm runs several stage-1s CONCURRENTLY and an
  # unserialized read-modify-write loses entries (last mv wins).
  [ -z "$1" ] && return 0
  (
    flock -x 9
    { cat "$SEEN_FILE" 2>/dev/null; printf '%s\n' "$1"; } |
      tail -n "$SEEN_CAP" > "$SEEN_FILE.tmp"
    mv "$SEEN_FILE.tmp" "$SEEN_FILE"
  ) 9>"$SEEN_FILE.lock"
}

# Short status reply. Never fatal, but never silent either: a failed ack
# is logged. Replies go to the sender by default; xmpplg-send resolves
# the spool directory from the daemon's config (~/.config/xmpplg).
send_ack() { # $1 = recipient; $2 = text
  xmpplg-send -- "$1" "$2" || log "ack send FAILED: $2"
}

# Hand the reply to the daemon's out/ spool — xmpplg-send does the
# atomic temp+fsync+rename; from there the DAEMON owns delivery (retry
# while online, unlink on success, journal log). We only guarantee the
# handoff: retry a few times, then dead-letter so the reply is never
# silently lost.
send_reply() { # $1 = recipient; $2 = text; returns non-zero if it could not be queued
  local i rc
  for i in 1 2 3; do
    xmpplg-send -- "$1" "$2"
    rc=$?
    [ "$rc" -eq 0 ] && return 0
    log "xmpplg-send attempt $i failed (rc=$rc)"
    sleep $((i * 3))
  done
  return 1
}

dead_letter() { # $1 = recipient; rest of args = header lines; reply on stdin
  local to="$1"; shift
  local dl
  dl="$DEAD_DIR/$(date +%s)-$$.reply"
  mkdir -p "$DEAD_DIR"
  {
    printf 'time: %s\nto: %s\n' "$(date -Is)" "$to"
    printf '%s\n' "$@"
    echo
    cat
  } > "$dl"
  log "dead-lettered to $dl"
}

busy_ack() { # $1 = recipient; $2 = reason
  local sid
  sid=$(cat "$SESSION_STATE" 2>/dev/null || echo '?')
  log "$2"
  send_ack "$1" "busy: still working on session ${sid:-?} — message dropped"
}

worker() { # $1 = work file holding the message body
  local work="$1" input sid rc agent_out reply to

  to=$(sed -n 's/^To: //p' "$work".to 2>/dev/null || true)
  to="${TO:-$to}"

  mkdir -p "$STATE_DIR" "$DEAD_DIR"

  # Single flight: hold the lock for the worker's whole life. The daemon
  # may have spawned us even though a worker is already running (the
  # stage-1 probe is advisory; this flock is authoritative).
  exec 9>"$LOCKFILE"
  if ! flock -n 9; then
    busy_ack "$to" "worker: lock busy; dropping message"
    rm -f "$work" "$work".to
    exit 0
  fi

  input=$(cat "$work")
  rm -f "$work" "$work".to

  if [ ! -s "$SESSION_STATE" ]; then
    echo "gw-$(date +%s)" > "$SESSION_STATE"
  fi
  sid=$(cat "$SESSION_STATE")
  log "worker: start (to $to, session $sid, ${#input} chars)"

  if [ -n "$AGENT_BIN" ] && ! command -v "$AGENT_BIN" >/dev/null 2>&1; then
    log "worker: agent '$AGENT_BIN' NOT FOUND on PATH=$PATH"
    send_reply "$to" "agent '$AGENT_BIN' not found on this machine (PATH=$PATH)" \
      || dead_letter "$to" "error: agent not found" <<< ""
    exit 0
  fi

  agent_out=$(mktemp "$STATE_DIR/agent-out.XXXXXX")
  run_agent "$sid" "$input" >"$agent_out" 2>>"$LOG"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    log "worker: agent exited $rc (session $sid)"
    reply="agent failed (exit $rc); see $LOG"
  else
    reply=$(cat "$agent_out")
    [ -n "$reply" ] || reply="(empty reply)"
  fi
  rm -f "$agent_out"

  if ! send_reply "$to" "$reply"; then
    dead_letter "$to" "session: $sid" "agent_rc: $rc" <<< "$reply"
    log "worker: reply could NOT be queued after retries"
  else
    log "worker: done (session $sid, reply queued)"
  fi
  exit 0
}

main() {
  mkdir -p "$STATE_DIR" "$DEAD_DIR"

  local msg_file="${1:-}"
  if [ -z "$msg_file" ] || [ ! -f "$msg_file" ]; then
    log "no message file argument"
    exit 1
  fi

  # Replay check first: the spool header's `Id:` line carries the stanza
  # id (line 4). Servers that replay keep the id stable, so a hit
  # here means "already processed" — drop silently (no ack, no agent).
  local msg_id
  msg_id=$(sed -n 's/^Id: //p' "$msg_file" | head -n 1 | tr -d '[:space:]')
  if is_duplicate "$msg_id"; then
    log "replay of id ${msg_id:-?}; dropping (already processed)"
    exit 0
  fi

  # Parse the spool message header (line 1 is `From: <jid>[/resource]`).
  local from_jid
  from_jid=$(sed -n '1s/^From: //p' "$msg_file" | sed 's|/.*$||' | tr -d '[:space:]')
  if [ -n "$FROM_ALLOWED" ] && [ "$from_jid" != "$FROM_ALLOWED" ]; then
    log "ignored message from '${from_jid:-unknown}'"
    exit 0
  fi

  # Reply target: fixed TO from config, else the message sender.
  local reply_to="${TO:-$from_jid}"

  # Record the id NOW (before ack/agent): if this process dies mid-flight
  # the message is gone anyway (the daemon deletes the spool file on
  # exit) — better a lost message than an endless replay loop.
  mark_seen "$msg_id"

  # The body is everything after the 5-line header (From/Date/Type/Id/blank).
  local input
  input=$(tail -n +6 "$msg_file")

  # "new" (case/whitespace tolerant) rotates to a fresh session id.
  # Fast path: no agent run, no lock needed.
  if [[ "$input" =~ ^[[:space:]]*[nN][eE][wW][[:space:]]*$ ]]; then
    local new_id
    new_id="gw-$(date +%s)-$$"
    echo "$new_id" > "$SESSION_STATE"
    log "rotated session -> $new_id"
    send_ack "$reply_to" "Started new session $new_id"
    exit 0
  fi

  # Hand the body to the worker via a work file: the daemon deletes the
  # message file the moment THIS process exits, so the worker must never
  # re-read it.
  local work
  work="$STATE_DIR/work-$(date +%s%N)-$$"
  tail -n +6 "$msg_file" > "$work"
  printf '%s' "$reply_to" > "$work".to

  # Advisory fast-path probe: if a worker is already running, answer busy
  # now instead of spawning a doomed worker. Two stage-1s can both pass
  # this probe in a storm — fine; the worker's flock is authoritative.
  if ! (exec 9>"$LOCKFILE"; flock -n 9); then
    busy_ack "$reply_to" "stage-1: lock busy (pre-check); dropping message"
    rm -f "$work" "$work".to
    exit 0
  fi

  send_ack "$reply_to" "Message received, processing..."

  # Detach into a NEW SESSION so neither the daemon's handler-timeout
  # killpg nor a daemon restart can reach the worker.
  local script
  script=$(readlink -f "$0")
  if ! setsid --fork "$script" --worker "$work" </dev/null >>"$LOG" 2>&1; then
    log "setsid dispatch FAILED; running worker inline (fallback)"
    worker "$work"
  fi
  exit 0
}

if [ "${1:-}" = "--worker" ]; then
  worker "${2:?worker requires a work file}"
fi
main "$@"