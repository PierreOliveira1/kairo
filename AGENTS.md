# Kairo — project conventions

Always-on autonomy kernel in Rust + SQLite (WAL/FTS5). This document applies to
the whole workspace and complements the global `AGENTS.md`.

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
- The only operator-configured shell exceptions are `hooks` shell targets,
  `triage.prefilter_cmd`, and `session.wake_cmd`; they run with `env_clear()`.
  `session.wake_cmd` may substitute only `{{agent_id}}` (validated); event
  metadata travels through environment variables and stdin JSON, never through
  the command string.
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
