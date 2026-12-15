//! Spool file protocol: parsing files moved into `out/`,
//! writing received messages into `in/`, queueing outgoing messages into
//! `out/` (the `xmpplg-send` helper's job), and the `<sec>.<usec>` timestamp
//! naming.
//!
//! Layout: `<spool-root>/<account-name>/{in,out}`. The spool is
//! EPHEMERAL tmpfs IPC state, not durable storage: `in/` files are deleted
//! by the daemon once the `on_message` handler exits, `out/` files are
//! unlinked on send success (the legacy `sent/` directory is retired), and
//! nothing survives a restart. Steady state: both directories empty.
//!
//! Pure file operations only — no XMPP connections, no tokio — so the whole
//! module is unit-testable without a server (AGENTS.md rule).

use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;

/// `<sec>.<usec>` timestamp used for stanza ids and spool file names
/// (legacy parity: `snprintf(id, "%ld.%06ld", tv_sec, tv_usec)`).
pub fn timestamp_id() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before UNIX_EPOCH");
    format!("{}.{:06}", now.as_secs(), now.subsec_micros())
}

/// Ensure an account spool directory and its `in/`, `out/` subdirs exist,
/// each forced to mode 0700. The explicit tightening matters outside a
/// systemd user manager: under the `/run/xmpplg` fallback (or any custom
/// `spool` path) create_dir_all would use umask-default permissions, and a
/// world-writable spool lets any local user inject forged `in/` messages
/// (which run the on_message handler) or read incoming bodies.
/// No `sent/` — outgoing files are unlinked on send success instead.
pub fn ensure_spool_dirs(account_dir: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    for sub in ["", "in", "out"] {
        let dir = if sub.is_empty() {
            account_dir.to_path_buf()
        } else {
            account_dir.join(sub)
        };
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("creating spool directory {}", dir.display()))?;
        #[cfg(unix)]
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("setting mode on {}", dir.display()))?;
    }
    Ok(())
}

/// Result of parsing a file moved into `spool/out`.
#[derive(Debug, PartialEq, Eq)]
pub struct OutFile {
    /// Recipient from the `To: ` header, if present and non-empty.
    pub to: Option<String>,
    /// Message body: everything after the `To: ` header and any leading
    /// whitespace. `None` if there is no recipient or the body is empty
    /// (whitespace-only counts as empty — legacy parity).
    pub body: Option<String>,
}

/// Parse the `To: <jid>\n\n<body>` format (legacy parity).
///
/// Quirks deliberately preserved from the C original:
/// - the header must be exactly `To: ` (with the trailing space); a file
///   without it has no recipient and is not sent;
/// - the recipient token ends at the first whitespace character;
/// - all leading whitespace (newlines included) before the body is skipped;
/// - a whitespace-only remainder counts as an empty body.
///
/// Deliberate deviation: the legacy code read at most 4095 bytes of
/// the file; we read the whole thing (callers use `read_to_string`).
pub fn parse_out_file(content: &str) -> OutFile {
    let Some(rest) = content.strip_prefix("To: ") else {
        return OutFile {
            to: None,
            body: None,
        };
    };
    // Recipient token: up to the first whitespace character.
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    let to = &rest[..end];
    if to.is_empty() {
        return OutFile {
            to: None,
            body: None,
        };
    }
    // Body: everything after the token, leading whitespace skipped.
    let body = rest[end..].trim_start_matches(char::is_whitespace);
    OutFile {
        to: Some(to.to_string()),
        body: if body.is_empty() {
            None
        } else {
            Some(body.to_string())
        },
    }
}

/// What the daemon should do with an `out/` file's content (outbound
/// semantics). Read failures never reach here — the daemon treats those as
/// transient (leave the file in `out/`, retry after the cooldown).
#[derive(Debug, PartialEq, Eq)]
pub enum Disposition {
    /// Valid recipient and non-empty body: send it; unlink on success.
    Send { to: jid::Jid, body: String },
    /// The file can never be sent — unlink it so `out/` drains back to
    /// empty (steady state). Legacy retired these to `sent/`; the
    /// daemon logs the reason instead.
    Discard(Unsendable),
}

/// Why an `out/` file can never be sent.
#[derive(Debug, PartialEq, Eq)]
pub enum Unsendable {
    /// No `To: ` header (or an empty recipient token).
    NoRecipient,
    /// Recipient present, but the body is empty (whitespace-only counts).
    EmptyBody,
    /// The `To:` value does not parse as a JID.
    InvalidJid,
}

/// Classify `out/` file content per outbound semantics. Pure function;
/// the daemon acts on the result (send / unlink+log).
pub fn classify(content: &str) -> Disposition {
    let parsed = parse_out_file(content);
    let Some(to_str) = parsed.to else {
        return Disposition::Discard(Unsendable::NoRecipient);
    };
    let Some(body) = parsed.body else {
        return Disposition::Discard(Unsendable::EmptyBody);
    };
    match to_str.parse::<jid::Jid>() {
        Ok(to) => Disposition::Send { to, body },
        Err(_) => Disposition::Discard(Unsendable::InvalidJid),
    }
}

/// Max attempts to land an `out/` file before giving up. Only reached on a
/// same-microsecond `<sec>.<usec>` name collision between concurrent
/// senders, which is effectively impossible; the bound just keeps the loop
/// finite.
const MAX_QUEUE_ATTEMPTS: u32 = 5;

/// Producer side of the `out/` protocol (used by the `xmpplg-send` helper):
/// atomically move a well-formed `To: <jid>\n\n<body>` file into
/// `<account-dir>/out/`, where the daemon picks it up (layout:
/// `account-dir` is `<spool-root>/<account-name>`, containing `in/` and
/// `out/`).
///
/// Contract:
/// - the file is written to a temp file **in the account spool directory**
///   — the same filesystem as `out/`, so the final step is a true atomic
///   rename and the watcher sees one complete-file event ("move in",
///   not "create in place"; the daemon matches the resulting
///   `Modify(Name(To))` event);
/// - content is fsync'd before the rename, so the daemon can never observe
///   a partially written file, even across a crash;
/// - the rename uses `renameat2(RENAME_NOREPLACE)` (via tempfile's
///   `persist_noclobber`): atomic, and a same-microsecond timestamp
///   collision fails instead of clobbering another sender's message;
/// - mode 0644 (legacy parity: the shell helper chmod'd its mktemp file).
///
/// Validation is fail-fast here (valid JID, non-empty recipient and body)
/// — a deliberate deviation from legacy, which wrote anything and let the
/// daemon silently drop bad files. The daemon still validates on
/// its side ([`classify`]), for files written by other producers.
pub fn queue_outgoing(account_dir: &Path, to: &str, body: &str) -> anyhow::Result<PathBuf> {
    anyhow::ensure!(!to.is_empty(), "recipient is empty");
    anyhow::ensure!(!body.is_empty(), "message body is empty");
    to.parse::<jid::Jid>()
        .with_context(|| format!("invalid recipient JID {to:?}"))?;

    let out_dir = account_dir.join("out");
    anyhow::ensure!(
        out_dir.is_dir(),
        "account spool directory {} not found — is xmpplg running with this spool configured?",
        account_dir.display()
    );

    // No trailing-newline artifact: the legacy shell helper's `echo` appended
    // one, so every legacy message went out with a stray trailing \n. We keep
    // the body byte-exact instead — file is `To: <jid>\n\n<body>`.
    let content = format!("To: {to}\n\n{body}");

    // The <sec>.<usec> name in out/ follows the protocol's timestamp
    // convention; on a collision, regenerate and retry (the failed temp
    // file is cleaned up when the error value is dropped).
    let mut attempt = 0;
    loop {
        attempt += 1;
        let tmp = write_out_temp(account_dir, &content)?;
        let dest = out_dir.join(timestamp_id());
        match tmp.persist_noclobber(&dest) {
            Ok(_file) => return Ok(dest),
            Err(e)
                if e.error.kind() == std::io::ErrorKind::AlreadyExists
                    && attempt < MAX_QUEUE_ATTEMPTS =>
            {
                continue;
            }
            Err(e) => {
                return Err(anyhow::Error::new(e.error)
                    .context(format!("moving message file into {}", out_dir.display())))
            }
        }
    }
}

/// Create the filled, synced, 0644 temp file for [`queue_outgoing`].
fn write_out_temp(account_dir: &Path, content: &str) -> anyhow::Result<tempfile::NamedTempFile> {
    write_out_temp_with_prefix(account_dir, "xmpplg-send.", content)
}

/// Shared temp-file writer: filled, fsync'd, mode 0644, created inside
/// `dir` so a later rename within it is atomic (same filesystem).
fn write_out_temp_with_prefix(
    dir: &Path,
    prefix: &str,
    content: &str,
) -> anyhow::Result<tempfile::NamedTempFile> {
    let mut tmp = tempfile::Builder::new()
        .prefix(prefix)
        .tempfile_in(dir)
        .with_context(|| format!("creating temp file in {}", dir.display()))?;
    tmp.write_all(content.as_bytes())
        .with_context(|| format!("writing message file in {}", dir.display()))?;
    tmp.as_file()
        .sync_all()
        .context("syncing message file to disk")?;
    // Legacy parity: the shell helper chmod 644'd its mktemp file so the
    // daemon user could always read it (tempfile creates with 0600).
    #[cfg(unix)]
    {
        std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o644))
            .with_context(|| format!("setting mode on {}", tmp.path().display()))?;
    }
    Ok(tmp)
}

/// Write a received message to `<account-dir>/in/<sec>.<usec>` in the
/// header format: `From:`, `Date:`, `Type:`, `Id:`, blank line, body.
/// The file is transient — the daemon deletes it once the configured
/// `on_message` handler exits.
///
/// Deviation from legacy: missing header values are written as empty
/// strings instead of glibc's `(null)` artifact.
pub fn write_in_message(
    account_dir: &Path,
    from: &str,
    msg_type: &str,
    msg_id: &str,
    body: &str,
    date: &str,
) -> anyhow::Result<PathBuf> {
    let content = format!("From: {from}\nDate: {date}\nType: {msg_type}\nId: {msg_id}\n\n{body}\n");
    // Same publish discipline as queue_outgoing: temp file in `in/`
    // (same filesystem), fsync, then RENAME_NOREPLACE into
    // `in/<sec>.<usec>` — a same-microsecond collision between two
    // concurrent deliveries (a reconnect replay burst is exactly that)
    // regenerates the name instead of silently truncating the earlier
    // message. Mode 0644 like out/ files; privacy comes from the 0700
    // directories ([`ensure_spool_dirs`]).
    let in_dir = account_dir.join("in");
    let mut attempt = 0;
    loop {
        attempt += 1;
        let tmp = write_out_temp_with_prefix(&in_dir, "xmpplg-in.", &content)?;
        let dest = in_dir.join(timestamp_id());
        match tmp.persist_noclobber(&dest) {
            Ok(_file) => return Ok(dest),
            Err(e)
                if e.error.kind() == std::io::ErrorKind::AlreadyExists
                    && attempt < MAX_QUEUE_ATTEMPTS =>
            {
                continue;
            }
            Err(e) => {
                return Err(anyhow::Error::new(e.error).context(format!(
                    "publishing incoming message file into {}",
                    in_dir.display()
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_out_file() {
        let parsed = parse_out_file("To: bob@example.com\n\nhello there");
        assert_eq!(
            parsed,
            OutFile {
                to: Some("bob@example.com".into()),
                body: Some("hello there".into()),
            }
        );
    }

    #[test]
    fn parses_single_newline_separator() {
        // Legacy skipped *all* whitespace after the recipient token, so a
        // single \n behaves like the canonical blank line.
        let parsed = parse_out_file("To: bob@example.com\nhello");
        assert_eq!(parsed.body.as_deref(), Some("hello"));
    }

    #[test]
    fn parses_crlf() {
        let parsed = parse_out_file("To: bob@example.com\r\n\r\nbody\r\n");
        assert_eq!(parsed.to.as_deref(), Some("bob@example.com"));
        assert_eq!(parsed.body.as_deref(), Some("body\r\n"));
    }

    #[test]
    fn preserves_multiline_body() {
        let parsed = parse_out_file("To: bob@example.com\n\nline1\nline2\n");
        assert_eq!(parsed.body.as_deref(), Some("line1\nline2\n"));
    }

    #[test]
    fn no_to_header_means_no_recipient() {
        // Even with body text, a missing `To: ` header is not sendable
        // (legacy: "No recipients in ..., can't send").
        let parsed = parse_out_file("just some text\n");
        assert_eq!(parsed.to, None);
    }

    #[test]
    fn to_header_requires_exact_prefix() {
        // Legacy strncmp'd exactly "To: " — "To:bob" has no recipient.
        let parsed = parse_out_file("To:bob@example.com\n\nhello");
        assert_eq!(parsed.to, None);
    }

    #[test]
    fn empty_recipient_token() {
        // "To: \n..." — the token is empty ⇒ no recipient.
        let parsed = parse_out_file("To: \n\nhello");
        assert_eq!(parsed.to, None);
    }

    #[test]
    fn missing_body_is_none() {
        let parsed = parse_out_file("To: bob@example.com");
        assert_eq!(parsed.to.as_deref(), Some("bob@example.com"));
        assert_eq!(parsed.body, None);

        let parsed = parse_out_file("To: bob@example.com\n\n");
        assert_eq!(parsed.body, None);
    }

    #[test]
    fn whitespace_only_body_is_empty() {
        // Legacy: after skipping whitespace, s[0]==0 ⇒ "empty, nothing to
        // send". Whitespace-only bodies count as empty.
        let parsed = parse_out_file("To: bob@example.com\n\n   \n\t ");
        assert_eq!(parsed.body, None);
    }

    #[test]
    fn recipient_token_ends_at_first_space() {
        // "To: bob extra" ⇒ recipient "bob", body "extra" (legacy token
        // scan stopped at the first whitespace).
        let parsed = parse_out_file("To: bob extra");
        assert_eq!(parsed.to.as_deref(), Some("bob"));
        assert_eq!(parsed.body.as_deref(), Some("extra"));
    }

    #[test]
    fn timestamp_id_format() {
        let id = timestamp_id();
        let (sec, usec) = id.split_once('.').unwrap();
        assert!(sec.parse::<u64>().unwrap() > 1_600_000_000);
        assert_eq!(usec.len(), 6);
        assert!(usec.parse::<u64>().unwrap() < 1_000_000);
    }

    #[test]
    fn write_in_message_format() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path();
        std::fs::create_dir(spool.join("in")).unwrap();

        let path = write_in_message(
            spool,
            "alice@example.com",
            "chat",
            "123.456",
            "hello\nworld",
            "Mon, 01 Jan 2024 00:00:00 +0000",
        )
        .unwrap();

        // Filename is <sec>.<usec> inside in/.
        assert_eq!(path.parent(), Some(spool.join("in").as_path()));
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(name.contains('.') && name.len() > 10, "bad name {name}");

        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.starts_with(
            "From: alice@example.com\n\
             Date: Mon, 01 Jan 2024 00:00:00 +0000\n\
             Type: chat\n\
             Id: 123.456\n\
             \n"
        ));
        assert!(content.ends_with("hello\nworld\n"));
    }

    fn fake_spool() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        ensure_spool_dirs(dir.path()).unwrap();
        dir
    }

    #[test]
    fn queue_outgoing_roundtrips_through_parser() {
        let dir = fake_spool();
        let dest = queue_outgoing(dir.path(), "bob@example.com", "hello there").unwrap();

        // Lands in out/ with the <sec>.<usec> naming convention.
        assert_eq!(dest.parent(), Some(dir.path().join("out").as_path()));
        let name = dest.file_name().unwrap().to_string_lossy();
        assert!(name.contains('.') && name.len() > 10, "bad name {name}");

        let content = std::fs::read_to_string(&dest).unwrap();
        assert_eq!(content, "To: bob@example.com\n\nhello there");

        // The daemon-side parser reads it back exactly.
        let parsed = parse_out_file(&content);
        assert_eq!(parsed.to.as_deref(), Some("bob@example.com"));
        assert_eq!(parsed.body.as_deref(), Some("hello there"));
    }

    #[test]
    fn queue_outgoing_preserves_multiline_body() {
        let dir = fake_spool();
        let dest = queue_outgoing(dir.path(), "bob@example.com", "line1\nline2").unwrap();
        let content = std::fs::read_to_string(&dest).unwrap();
        assert_eq!(content, "To: bob@example.com\n\nline1\nline2");
    }

    #[test]
    fn queue_outgoing_leaves_no_temp_litter() {
        let dir = fake_spool();
        for _ in 0..3 {
            queue_outgoing(dir.path(), "bob@example.com", "hi").unwrap();
        }
        // Account spool dir holds only in/, out/ (sent/ retired) —
        // no xmpplg-send.* leftovers.
        let mut root: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        root.sort();
        assert_eq!(root, ["in", "out"]);
        assert_eq!(
            std::fs::read_dir(dir.path().join("out")).unwrap().count(),
            3
        );
    }

    #[test]
    #[cfg(unix)]
    fn queue_outgoing_sets_mode_0644() {
        use std::os::unix::fs::PermissionsExt;
        let dir = fake_spool();
        let dest = queue_outgoing(dir.path(), "bob@example.com", "hi").unwrap();
        let mode = std::fs::metadata(&dest).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o644);
    }

    #[test]
    fn queue_outgoing_rejects_invalid_jid() {
        let dir = fake_spool();
        let err = queue_outgoing(dir.path(), "not a jid", "hello").unwrap_err();
        assert!(err.to_string().contains("invalid recipient JID"));
        // Nothing written, no temp litter.
        assert_eq!(
            std::fs::read_dir(dir.path().join("out")).unwrap().count(),
            0
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn queue_outgoing_rejects_empty_recipient_or_body() {
        let dir = fake_spool();
        assert!(queue_outgoing(dir.path(), "", "hello").is_err());
        assert!(queue_outgoing(dir.path(), "bob@example.com", "").is_err());
        assert_eq!(
            std::fs::read_dir(dir.path().join("out")).unwrap().count(),
            0
        );
    }

    #[test]
    fn queue_outgoing_fails_without_spool_dirs() {
        let dir = tempfile::tempdir().unwrap();
        // No ensure_spool_dirs: out/ missing ⇒ clear error, not a crash.
        let err = queue_outgoing(dir.path(), "bob@example.com", "hi").unwrap_err();
        assert!(err.to_string().contains("not found"));
    }

    #[test]
    fn ensure_spool_dirs_creates_subdirs() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");
        ensure_spool_dirs(&spool).unwrap();
        for sub in ["", "in", "out"] {
            assert!(spool.join(sub).is_dir());
        }
        // The `sent/` directory is retired.
        assert!(!spool.join("sent").exists());
    }

    #[test]
    #[cfg(unix)]
    fn ensure_spool_dirs_forces_mode_0700() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");
        // Pre-create with loose perms to prove ensure_spool_dirs TIGHTENS
        // them (a custom/fallback spool root must never stay world-writable).
        std::fs::create_dir_all(&spool).unwrap();
        std::fs::set_permissions(&spool, std::fs::Permissions::from_mode(0o777)).unwrap();
        ensure_spool_dirs(&spool).unwrap();
        for sub in ["", "in", "out"] {
            let mode = std::fs::metadata(spool.join(sub))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(
                mode & 0o777,
                0o700,
                "{} not 0700",
                spool.join(sub).display()
            );
        }
    }

    #[test]
    fn classify_valid_file_sends() {
        match classify("To: bob@example.com\n\nhello there") {
            Disposition::Send { to, body } => {
                assert_eq!(to.to_string(), "bob@example.com");
                assert_eq!(body, "hello there");
            }
            other => panic!("expected Send, got {other:?}"),
        }
    }

    #[test]
    fn classify_no_recipient_is_discarded() {
        assert_eq!(
            classify("just some text\n"),
            Disposition::Discard(Unsendable::NoRecipient)
        );
        assert_eq!(
            classify("To: \n\nhello"),
            Disposition::Discard(Unsendable::NoRecipient)
        );
    }

    #[test]
    fn classify_empty_body_is_discarded() {
        assert_eq!(
            classify("To: bob@example.com"),
            Disposition::Discard(Unsendable::EmptyBody)
        );
        // Whitespace-only body counts as empty (legacy parity).
        assert_eq!(
            classify("To: bob@example.com\n\n   \n\t "),
            Disposition::Discard(Unsendable::EmptyBody)
        );
    }

    #[test]
    fn classify_invalid_jid_is_discarded() {
        // "@example.com" has an empty local part ⇒ jid::Error::NodeEmpty.
        // (Note: "not a jid" would NOT work here — the recipient token
        // ends at the first space, and "not" parses as a server-style
        // bare JID.)
        assert_eq!(
            classify("To: @example.com\n\nhi"),
            Disposition::Discard(Unsendable::InvalidJid)
        );
    }
}
