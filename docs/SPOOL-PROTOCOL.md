# Spool protocol

The spool-file protocol is the public API of the gateway. Changes to the
file formats below are breaking changes and must be documented here.

## Layout

```text
<spool-root>/<account-name>/
├── in/    received messages (daemon-written, transient)
└── out/   outgoing messages (producer-written, transient)
```

- `spool-root` defaults to `$XDG_RUNTIME_DIR/xmpplg` (per-user tmpfs;
  `/run/xmpplg` outside a systemd user manager), overridable via the
  `spool` config key.
- `account-name` is configured **separately** from the XMPP username, so
  directory names never contain `@` or need escaping. Validated as a
  single path component: `[A-Za-z0-9._-]+`, no `..`, no leading dot.
- There is no `sent/` directory (the original C daemon had one): outgoing
  files are unlinked on successful send.

The spool is ephemeral: the daemon creates it at startup (all directories
forced to mode 0700) and clears `in/`+`out/` on graceful shutdown. After a
crash the tmpfs residue survives until the login session ends, and leftover
`out/` files are re-processed on the next run. The unit deliberately has no
`RuntimeDirectory=` — the spool root is a config key.

## Outgoing files (`out/`)

Format, byte-exact:

```text
To: <jid>\n\n<body>
```

- The header must be exactly `To:` followed by one space. The recipient
  token ends at the first whitespace character.
- The body is everything after the header line and any leading
  whitespace. A whitespace-only body counts as empty.
- Files must be **moved** into `out/` (atomic rename), not created in
  place — this is the atomicity contract and what the watcher matches on.
- File names are `<sec>.<usec>` timestamps (also used as the XMPP stanza
  id when the message is sent).

Daemon disposition of each file found in `out/`:

- valid `To:` + non-empty body + parseable JID: send, unlink on success
- no `To:` header / empty recipient: discard (unlink, log)
- empty (whitespace-only) body: discard (unlink, log)
- recipient does not parse as a JID: discard (unlink, log)

Files are only processed while the connection is online; a send that
times out mid-flight leaves the file in place for retry (15 s cooldown),
which can deliver a message twice.

### Producer contract (`xmpplg-send`)

`xmpplg-send <jid> <body>` implements the contract correctly:

1. fail-fast validation (non-empty recipient/body; JID parse);
2. write the content to a temp file **in the account spool directory**
   (same filesystem as `out/`, so the final step is a true rename — never
   `$TMPDIR`, which can cross filesystems and silently degrade to
   copy+delete);
3. `fsync` before publishing, so the daemon never sees a partial file;
4. `renameat2(RENAME_NOREPLACE)` into `out/<sec>.<usec>` — atomic and
   non-clobbering; a same-microsecond collision between concurrent
   senders regenerates the timestamp and retries (max 5 attempts);
5. mode 0644.

Bodies round-trip byte-exact: no trailing-newline artifact.

Resolving the spool: `XMPLLG_SPOOL` env var, else the `spool` key (and
`account.name`) from the config file. Scripts should prefer config
resolution over hard-coded paths so they survive spool/name changes.

## Incoming files (`in/`)

Format, as written by the daemon:

```text
From: <jid>\n
Date: <RFC-822-ish local time>\n
Type: chat\n
Id: <stanza id>\n
\n
<body>\n
```

- `Date:` carries the message's XEP-0203 `<delay/>` stamp when the server
  provides one (rendered local, `%a, %d %b %Y %H:%M:%S %z`), else receipt
  time. Do not use it as a substitute for the `Id:` when deduplicating.
- Missing header values are written as empty strings.
- File names are `<sec>.<usec>` timestamps.

Lifecycle: the daemon runs the configured `on_message` handler as
`<on_message> <message-file-path>` and deletes the file **when the handler
exits**. Anything the handler needs from the file must be read before
dispatching background work. A `handler_timeout_secs` deadline (default
30 s) kills the handler's whole process group on expiry; work that must
outlive the handler should detach (`setsid`) — see the example handler.

The daemon auto-replies `subscribed`/`unsubscribed` to presence subscribe
requests, like the original.
