# Kairo - project conventions

Always-on autonomy kernel in Rust + SQLite (WAL/FTS5). This document applies to
the whole workspace and complements the global `AGENTS.md`.

## Project shape

- Four crates: `kairo-core` (domain and configuration), `kairo-db` (SQLite),
  `kairo-ipc` (Unix socket protocol), and `kairo-cli` (daemon and CLI).
- Session-First: a live harness claims work with `kairo next` or `kairo wait`;
  Kairo schedules and records the work but never spawns or sandboxes the
  harness.

## Rust

- `edition = "2021"` and `resolver = "2"` across the workspace.
- Zero `unwrap()` and zero `expect()` in production code. These methods are
  allowed only inside `#[cfg(test)]`.
- Use typed errors with `thiserror` in library crates. The CLI uses `anyhow`.
- Prefer strong domain types (enums) over loose strings in public APIs.
- No `panic!`, `todo!()`, or `unimplemented!()` in production code.

## Running external tools

- Never use `/bin/sh -c` (or any shell) to run external tools.
- Always use `Command::new(bin).args(argv)` with arguments already split.
- The only operator-configured shell exceptions are `session.wake_cmd`, `hooks`
  shell targets, and `triage.prefilter_cmd`; they run with `env_clear()` and
  their own process group (`setsid`/`killpg`). Only `session.wake_cmd`
  substitutes `{{agent_id}}` (validated); event metadata never enters the
  command string.
- Do not add new dependencies without prior agreement.

## Tests and lint

- Always run tests with minimal parallelism, on the affected crate:

  ```
  cargo test -j 1 -p <crate> -- --test-threads=1
  ```

- Lint is mandatory and must be warning-free:

  ```
  cargo clippy -j 1 -p <crate> --all-targets -- -D warnings
  ```

- A unit test proves one behavior; do not test what the language, a library, or
  the framework already guarantees. Never mask a failure (no deleting tests, no
  `#[ignore]`, no weakening assertions).

## Git and builds

- Do not commit, push, or run `cargo build --release` without an explicit
  request.
- Do not merge, rebase, reset, stash, or switch branches.
