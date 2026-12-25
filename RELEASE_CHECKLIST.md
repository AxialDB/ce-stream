# Release checklist - v0.6.1

Use this before merge and tagging. Canonical binaries come from GitHub Actions, not a laptop. The workflow is in [`docs/releasing.md`](docs/releasing.md).

## Branch

Feature branch + PR: `issue-22/mysql-8-4-lts` with **`Fixes #22`** in the PR body. Do not commit directly to `main`.

## Pre-merge

- [ ] Workspace version `0.6.1` in `Cargo.toml` (and the four internal crates in `[workspace.dependencies]`); `ce-stream-mysql-binlog` `0.2.0`; `Cargo.lock` committed and `--locked` clean.
- [ ] `CHANGELOG.md` - `[0.6.1]` has its date, link references up to date.
- [ ] `docs/releases/v0.6.1.md` exists (filename matches git tag `v0.6.1`) and has its date.
- [ ] `docs/issues/22.md` - status Released in v0.6.1; `docs/INDEX.md` names v0.6.1.
- [ ] `README.md` - latest release `v0.6.1`, its highlights, Linux and Windows listed equally. (crates.io shows this README for every crate: its links are absolute.)
- [ ] Every Markdown link resolves: relative links name a file that exists, release links name a tag that exists or `v0.6.1`.
- [ ] PR **CI** job green (`fmt`, `clippy`, tests; no database).
- [ ] PR **Release** job green for **Linux x86_64** and **Windows x86_64** (package only).
- [ ] `cargo publish --dry-run` of `ce-stream-mysql-binlog` and `ce-stream-core` (the others resolve against crates.io only after these are there).
- [ ] No secrets staged (`ce-stream.toml`, harness `out/`, `releases/dist/`).

Crash harness is **not** a CI gate. Optional lab run before tag: [`scripts/crash-harness/README.md`](scripts/crash-harness/README.md).

## After merge to main

```powershell
git tag -a v0.6.1 -m "v0.6.1: MySQL 8.4 LTS"
git push origin v0.6.1
```

The Release workflow creates the GitHub Release and attaches Linux tar.gz, Windows zip, and `SHA256SUMS`.

## After the tag job

- [ ] Linux asset `ce-stream-v0.6.1-x86_64-unknown-linux-gnu.tar.gz`
- [ ] Windows asset `ce-stream-v0.6.1-x86_64-pc-windows-msvc.zip`
- [ ] `SHA256SUMS`
- [ ] Issue #22 closed

## crates.io

From the tag, in this order (`docs/releasing.md`, "crates.io"): `ce-stream-core`, `ce-stream-mysql`, `ce-stream-mongo`, `ce-stream-postgres`, `ce-stream-cli`. `ce-stream-mysql-binlog` stays 0.2.0, already there.

## AxialDB

Nothing has to change: its requirement `0.6.0` takes 0.6.1 with `cargo update`.
