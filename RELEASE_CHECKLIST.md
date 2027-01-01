# Release checklist - v0.7.0

Use this before merge and tagging. Canonical binaries come from GitHub Actions, not a laptop. The workflow is in [`docs/releasing.md`](docs/releasing.md).

## Branch

#22 is merged (`issue-22/mysql-8-4-lts`, PR 23), and #24, #25 and #26 (`issue-24-25-26/tls-ca-seed-mark-unsigned`, PR 27). The date and the released status come in a small pull request of their own before the tag. Do not commit directly to `main`.

## Pre-merge

- [ ] `docs/releases/vX.Y.Z.md` holds no relative link: the Release workflow makes it the GitHub Release's text, where a relative link leads nowhere. Links into the repository are written in full (`https://github.com/AxialDB/ce-stream/blob/main/...`).
- [ ] Workspace version `0.7.0` in `Cargo.toml` (and the four internal crates in `[workspace.dependencies]`); `ce-stream-mysql-binlog` `0.3.0` there and in its own `Cargo.toml`; `Cargo.lock` committed and `--locked` clean.
- [ ] `CHANGELOG.md` - `[0.7.0]` has its date, link references up to date.
- [ ] `docs/releases/v0.7.0.md` exists (filename matches git tag `v0.7.0`) and has its date.
- [ ] `docs/issues/22.md`, `24.md`, `25.md`, `26.md` - status Released in v0.7.0; `docs/INDEX.md` names v0.7.0.
- [ ] `README.md` - latest release `v0.7.0`, its highlights, Linux and Windows listed equally. (crates.io shows this README for every crate: its links are absolute.)
- [ ] Every Markdown link resolves: relative links name a file that exists, release links name a tag that exists or `v0.7.0`.
- [ ] PR **CI** job green (`fmt`, `clippy`, tests; no database).
- [ ] PR **Release** job green for **Linux x86_64** and **Windows x86_64** (package only).
- [ ] The ignored tests on a lab: `seed_mark_live`, `values_live` and `server_filter_live` (MongoDB 8.0 and 9.0), `tls_ca` (MySQL 8.4 and 9.x), `live` (PostgreSQL 17 and 18).
- [ ] `cargo publish --dry-run` of `ce-stream-mysql-binlog` and `ce-stream-core` (the others resolve against crates.io only after these are there).
- [ ] No secrets staged (`ce-stream.toml`, harness `out/`, `releases/dist/`).

Crash harness is **not** a CI gate. Lab run before the tag, MySQL (four modes, 8.4 and 9.x) and PostgreSQL (17 and 18): [`scripts/crash-harness/README.md`](scripts/crash-harness/README.md).

## After merge to main

```powershell
git tag -a v0.7.0 -m "v0.7.0: MySQL 8.4 LTS, tls_ca, the seed mark on Atlas, unsigned numbers"
git push origin v0.7.0
```

The Release workflow creates the GitHub Release and attaches Linux tar.gz, Windows zip, and `SHA256SUMS`.

## After the tag job

- [ ] Linux asset `ce-stream-v0.7.0-x86_64-unknown-linux-gnu.tar.gz`
- [ ] Windows asset `ce-stream-v0.7.0-x86_64-pc-windows-msvc.zip`
- [ ] `SHA256SUMS`
- [ ] Issues #24, #25 and #26 closed (#22 is)

## crates.io

From the tag, in this order (`docs/releasing.md`, "crates.io"): `ce-stream-core`, `ce-stream-mysql`, `ce-stream-mongo`, `ce-stream-postgres`, `ce-stream-cli`. Before them `ce-stream-mysql-binlog` 0.3.0.

## AxialDB

Its requirement becomes `0.7.0`. It adds `tls_ca` to the options of its MySQL capture, passes the copied collection to the MongoDB seed mark, and removes its own correction of unsigned values.
