//! Integration tests for the `xmpplg-send` helper binary against a fake
//! spool directory — no XMPP server needed (AGENTS.md rule).
//!
//! The contract under test: `xmpplg-send <to> <msg>`
//! produces a `To: <jid>\n\n<body>` file *moved* into
//! `<account-spool>/out/` with the `<sec>.<usec>` naming convention, mode
//! 0644, and nothing else left behind.

use std::path::Path;
use std::process::Command;

use xmpplg::spool;

fn xmpp_send() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_xmpplg-send"));
    // Keep the test hermetic regardless of the ambient environment.
    cmd.env_remove("XMPLLG_SPOOL");
    cmd
}

fn fake_spool() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    spool::ensure_spool_dirs(dir.path()).unwrap();
    dir
}

fn spool_arg(dir: &Path) -> (&'static str, String) {
    ("--spool", dir.to_string_lossy().into_owned())
}

fn out_files(spool_dir: &Path) -> Vec<String> {
    let mut v: Vec<_> = std::fs::read_dir(spool_dir.join("out"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

fn root_entries(spool_dir: &Path) -> Vec<String> {
    let mut v: Vec<_> = std::fs::read_dir(spool_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

#[test]
fn queues_message_into_out_and_roundtrips() {
    let dir = fake_spool();
    let (spool_flag, spool_path) = spool_arg(dir.path());

    let out = xmpp_send()
        .args([spool_flag, &spool_path, "bob@example.com", "hello there"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // Success is silent (legacy parity).
    assert!(out.stderr.is_empty(), "unexpected stderr");
    assert!(out.stdout.is_empty(), "unexpected stdout");

    let files = out_files(dir.path());
    assert_eq!(files.len(), 1, "expected exactly one file in out/");
    let name = &files[0];
    // <sec>.<usec> naming convention.
    let (sec, usec) = name.split_once('.').expect("name has a dot");
    assert!(sec.parse::<u64>().unwrap() > 1_600_000_000);
    assert_eq!(usec.len(), 6);

    let content = std::fs::read_to_string(dir.path().join("out").join(name)).unwrap();
    assert_eq!(content, "To: bob@example.com\n\nhello there");

    // The daemon-side parser reads it back exactly.
    let parsed = spool::parse_out_file(&content);
    assert_eq!(parsed.to.as_deref(), Some("bob@example.com"));
    assert_eq!(parsed.body.as_deref(), Some("hello there"));

    // No temp-file litter in the spool dir; only the protocol dirs remain
    // (sent/ retired).
    assert_eq!(root_entries(dir.path()), ["in", "out"]);
}

#[test]
#[cfg(unix)]
fn queued_file_is_mode_0644() {
    use std::os::unix::fs::PermissionsExt;
    let dir = fake_spool();
    let (spool_flag, spool_path) = spool_arg(dir.path());
    xmpp_send()
        .args([spool_flag, &spool_path, "bob@example.com", "hi"])
        .output()
        .unwrap();
    let files = out_files(dir.path());
    assert_eq!(files.len(), 1);
    let mode = std::fs::metadata(dir.path().join("out").join(&files[0]))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o644);
}

#[test]
fn multiline_message_is_preserved() {
    let dir = fake_spool();
    let (spool_flag, spool_path) = spool_arg(dir.path());
    xmpp_send()
        .args([spool_flag, &spool_path, "bob@example.com", "line1\nline2"])
        .output()
        .unwrap();
    let files = out_files(dir.path());
    assert_eq!(files.len(), 1);
    let content = std::fs::read_to_string(dir.path().join("out").join(&files[0])).unwrap();
    assert_eq!(content, "To: bob@example.com\n\nline1\nline2");
}

#[test]
fn rejects_invalid_recipient_without_writing() {
    let dir = fake_spool();
    let (spool_flag, spool_path) = spool_arg(dir.path());
    let out = xmpp_send()
        .args([spool_flag, &spool_path, "not a jid", "hello"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("invalid recipient JID"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out_files(dir.path()).is_empty());
    assert_eq!(root_entries(dir.path()), ["in", "out"]);
}

#[test]
fn rejects_empty_recipient_or_body() {
    let dir = fake_spool();
    let (spool_flag, spool_path) = spool_arg(dir.path());
    for (to, msg) in [("", "hello"), ("bob@example.com", "")] {
        let out = xmpp_send()
            .args([spool_flag, &spool_path, to, msg])
            .output()
            .unwrap();
        assert!(!out.status.success(), "accepted empty {to:?}/{msg:?}");
    }
    assert!(out_files(dir.path()).is_empty());
}

#[test]
fn fails_clearly_when_spool_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("no-such-spool");
    let out = xmpp_send()
        .args([
            "--spool",
            missing.to_str().unwrap(),
            "bob@example.com",
            "hi",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("not found"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn reads_spool_from_config_root_and_account_name() {
    // The config gives the spool ROOT and the account NAME; the
    // destination is <root>/<name> (the account spool directory).
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("run").join("xmpplg");
    let account_dir = root.join("agent-1");
    spool::ensure_spool_dirs(&account_dir).unwrap();

    let config_path = dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
spool = "{}"

[account]
name = "agent-1"
jid = "bot@example.com"
server = "example.com"
password = "secret"
"#,
            root.display()
        ),
    )
    .unwrap();

    let out = xmpp_send()
        .args([
            "--config",
            config_path.to_str().unwrap(),
            "bob@example.com",
            "via config",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let files = out_files(&account_dir);
    assert_eq!(files.len(), 1);
    let content = std::fs::read_to_string(account_dir.join("out").join(&files[0])).unwrap();
    assert_eq!(content, "To: bob@example.com\n\nvia config");
}

#[test]
fn errors_clearly_without_spool_or_config() {
    // No --spool, no config file: the account directory name cannot be
    // guessed, so fail loudly instead of writing somewhere arbitrary.
    let dir = tempfile::tempdir().unwrap();
    let missing_config = dir.path().join("no-such-config.toml");
    let out = xmpp_send()
        .args([
            "--config",
            missing_config.to_str().unwrap(),
            "bob@example.com",
            "hi",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("cannot resolve spool directory"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}
