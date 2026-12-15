# Packaging & release

How the `.deb` is built, what it contains, and the non-obvious constraints
that shape it. GitHub Actions runners are the **official build target**;
local builds are for testing only.

## What ships

- `usr/bin/xmpplg`, `usr/bin/xmpplg-send` — daemon + helper
- `usr/lib/systemd/user/xmpplg.service` — systemd **user** unit
- `usr/share/xmpplg/config.toml.example` — sample config (copy to
  `~/.config/xmpplg/config.toml`)
- `usr/share/doc/xmpplg/copyright` — DEP-5 copyright: GPL-3.0-only +
  MPL-2.0 notice
- `usr/share/doc/xmpplg/MPL-2.0.txt` — full MPL-2.0 text
  (belt-and-suspenders)

Per-user service model: no root, no `/etc` conffile, no sysusers, no
dedicated service user. Enabling is a per-user action
(`systemctl --user enable --now xmpplg`); the postinst only prints the
instructions.

## Licensing

GPL-3.0-only for this code; it links the MPL-2.0 xmpp-rs libraries.
Combining is permitted under MPL §3.3 ("Larger Work") provided MPL-covered
files remain available under MPL terms — satisfied by shipping unmodified
crates.io deps plus the MPL text and copyright notice in the package.
(Verified: xmpp-rs does not attach the Exhibit B "Incompatible With
Secondary Licenses" opt-out.) Do not strip MPL notices from upstream
files; if xmpp-rs is ever patched, patched files stay MPL.

## cargo-deb facts that shape this repo

These were verified against cargo-deb's source and cost real debugging
time; do not "simplify" them away:

- **The `systemd-units` metadata key is deliberately absent.** cargo-deb's
  systemd integration only ever installs *system* units and
  `/usr/lib/sysusers.d`. The user unit ships as a plain `assets` entry
  instead. Do not re-add the key.
- **The custom `packaging/copyright` asset REPLACES cargo-deb's
  auto-generated copyright file** (generation is skipped when an asset
  exists at `usr/share/doc/<pkg>/copyright`). The auto-generated one was
  GPL-text-only with no MPL mention — a near-miss we would have shipped.
- **Sample config lives in `/usr/share`, not `/usr/share/doc`**: Debian
  and Ubuntu base images ship `/etc/dpkg/dpkg.cfg.d/excludes` with
  `path-exclude=/usr/share/doc/*`, so anything under `doc/` may not exist
  after `dpkg -i` even though the archive contains it. The copyright
  file survives because it is path-included.
- **Custom `assets` replaces the `$auto` default**, so both binaries are
  listed explicitly.
- A supplied postinst must contain the `#DEBHELPER#` token (fragments are
  injected there).

## CI

Two deliberately split workflows:

- **`.github/workflows/quality-gate.yml`** — fmt, clippy (`-D warnings`),
  and tests on every push and PR. The only gate for branches/PRs, since
  build.yml never runs there.
- **`.github/workflows/build.yml`** — on master pushes, `v*` tags, and
  manual dispatch: builds the `.deb` with cargo-deb and publishes it as a
  GitHub Release (tag pushes → formal release; master builds →
  `build-<run>-<sha>` prerelease). Retention prunes only the *prereleases*
  down to the 10 newest (releases + their tags); formal `v*` releases are
  never auto-deleted. A smoke job then installs the `.deb` in
  `debian:trixie` and `ubuntu:24.04` containers and checks file layout,
  unit/config presence, binary execution, spool queuing (no server
  needed), and clean failure modes.

Tests never require a live XMPP server (fixtures/mocks for stanza logic;
static handler-script fixtures for handler tests — created once, exec'd
many times, mirroring the production shape where `on_message` names a
pre-installed program).

### Container smoke-test caveats

- Never assert on `/usr/share/doc` contents inside the container —
  assert on the archive (`dpkg-deb --contents`) or on the copyright
  file, because of the path-excludes above.
- When `set -x` output stops right after a passing step, suspect `set -e`
  killed a *later* command whose trace never flushed; re-run the exact
  script locally in the same image before blaming CI.
- Clean-failure checks use `env -u XMPLLG_SPOOL HOME=/empty-home
  xmpplg-send ...` (clap rejects `XMPLLG_SPOOL=""` as a missing value).