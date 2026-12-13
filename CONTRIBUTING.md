# Contributing to Kairo

Thank you for considering a contribution. Kairo is a Rust workspace with a
single binary crate and six library crates. This guide covers local setup,
project conventions, validation, and the pull request process.

## Requirements

- Rust stable (edition 2021).
- A Unix-like OS (Linux or macOS). The IPC transport is a Unix domain socket and
  the test suites are Unix-gated.
- Optional: Linux 5.13+ with Landlock for the Linux-only sandbox test.

SQLite is bundled through `rusqlite`; no system SQLite package is required.

## Setup

```bash
git clone <your-fork>
cd Kairo
cargo build
cargo test -j 1 -p kairo-core -- --test-threads=1
```

Install the binary for manual testing:

```bash
cargo install --path crates/kairo-cli
```

## Workspace structure

| Path | Contents |
| --- | --- |
| `crates/kairo-core` | Domain, configuration, policy, cron/time |
| `crates/kairo-db` | SQLite actor, schema, queue, leases, costs |
| `crates/kairo-ipc` | NDJSON request/response types, UDS server/client |
| `crates/kairo-runners` | CLI and OpenAI-compatible runners |
| `crates/kairo-sandbox` | Environment, process groups, Landlock |
| `crates/kairo-vault` | Encrypted secret vault |
| `crates/kairo-cli` | Binary, daemon, session claims, shim, hooks, triage, hygiene |
| `crates/kairo-cli/tests` | End-to-end and stress suites |
| `docs` | Architecture, configuration, security, CLI, deployment |
| `examples/growth-ops` | Complete example agent |
| `deploy` | systemd and launchd templates |

Read [docs/architecture.md](docs/architecture.md) before changing the event
pipeline, session claims, leases, or IPC.

## Conventions

The full set is in [AGENTS.md](AGENTS.md). The essentials:

- `edition = "2021"`, `resolver = "2"`.
- No `unwrap()`, `expect()`, `panic!`, `todo!()`, or `unimplemented!()` in
  production code. They are allowed in `#[cfg(test)]`.
- Library crates use typed `thiserror` errors; the CLI uses `anyhow`.
- Prefer domain enums over loose strings in public APIs.
- Never use `/bin/sh -c` (or any shell) to execute external tools. Use
  `Command::new(bin).args(argv)` with arguments already split. `hooks` shell
  targets, `triage.prefilter_cmd`, and `session.wake_cmd` are the only
  operator-configured shell exceptions.
- Do not add dependencies without discussing the need first.
- Keep user-facing behavior documented. If a CLI flag, configuration key, exit
  code, or security boundary changes, update `docs/` and the tests.

## Validation

Run all checks before opening a pull request:

```bash
cargo fmt --all -- --check
cargo clippy -j 1 --workspace --all-targets -- -D warnings
cargo test -j 1 --workspace -- --test-threads=1
```

Use `--locked` when validating CI or reproducibility:

```bash
cargo test --locked -j 1 --workspace -- --test-threads=1
```

Tests must run with minimal parallelism. Do not weaken assertions, delete
failing tests, or add `#[ignore]` to hide a failure. A bug fix should come with
a test that fails without the fix at the lowest layer that reproduces it.

### Linux and Landlock

The Landlock sandbox test is compiled only on Linux. On a Linux host with a
recent kernel:

```bash
cargo test -j 1 -p kairo-sandbox -- --test-threads=1
```

With Docker (the container needs the host kernel's Landlock syscalls and the
docker CLI running on Linux):

```bash
docker run --rm --security-opt seccomp=unconfined \
  -v "$PWD":/work -w /work rust:1 \
  cargo test --locked -j 1 -p kairo-sandbox -- --test-threads=1
```

If the kernel or container does not expose Landlock, the Linux-only test skips
and the rest of the suite still runs. If Docker's default seccomp profile
blocks the Landlock syscalls, keep `--security-opt seccomp=unconfined` for this
validation only. The test suite count varies by platform because of this
Linux-only test.

### Manual smoke test

```bash
export KAIRO_HOME="$(mktemp -d)"
cargo run -p kairo-cli -- init

# Run the daemon in the background and wait for its Unix socket.
cargo run -p kairo-cli -- daemon start &
until [ -S "$KAIRO_HOME/daemon.sock" ]; do sleep 0.1; done

# A live session claims one event, finishes it, and records the run.
cargo run -p kairo-cli -- emit --agent example --type message --json '{"text":"hi"}'
cargo run -p kairo-cli -- next --agent example
cargo run -p kairo-cli -- run finish --agent example --status done --summary "smoke test"
cargo run -p kairo-cli -- runs tail
```

`daemon start` runs in the foreground, so the example backgrounds it; the loop
waits for `daemon.sock` before the session commands run. `next` claims one event
and writes the session token, `run finish --agent` reads that token to close the
run, and `runs tail` shows the recorded run. Stop the background daemon when
done. `daemon start --once` processes a single daemon round and exits.

## Pull requests

1. Fork the repository and create a focused branch.
2. Keep commits small and describe the behavior changed, not just the files.
3. Add or update tests for every behavior change.
4. Update documentation when commands, configuration, exit codes, or security
   behavior change.
5. Run the full validation commands above.
6. Open a pull request using the template. Explain the motivation, the approach,
   and any trade-offs or limits.

Do not include secrets, credentials, private keys, or vault data in issues,
commits, or test fixtures. Use temporary directories and dummy values in tests.

## Reporting security issues

Do not open a public issue for a vulnerability. Follow
[SECURITY.md](SECURITY.md) and use GitHub Security Advisories for private
reporting.

## Code of conduct

Participation is governed by [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
