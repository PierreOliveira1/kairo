# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-13

First public release. Kairo is an always-on autonomy runtime for AI agents built
on Rust and SQLite.

### Added

#### Durable core (Slice 1)

- Cargo workspace with seven crates: `kairo-core`, `kairo-db`, `kairo-ipc`,
  `kairo-runners`, `kairo-sandbox`, `kairo-vault`, and `kairo-cli`.
- SQLite storage with WAL, FTS5, foreign keys, `busy_timeout`, and a dedicated
  single-writer actor over a bounded `mpsc` channel.
- Schema for events, entity leases, runs, memories, schedules, approvals, tool
  audits, and agent mode overrides.
- Declarative `config.toml`, `runners.toml`, and `agent.toml` loading with strict
  validation.
- CLI runner execution with `{{prompt}}`, `{{max_turns}}`, `{{run_id}}`, and
  `{{agent_id}}` templates, no implicit shell, and usage parsers for Claude
  stream JSON, OpenCode JSON, and plain output.
- Daemon with a bounded worker pool, entity locks, lease heartbeat, expiry
  recovery, retry limits, paused-agent handling, and graceful shutdown.
- Commands: `init`, `daemon start [--once]`, `emit`, `agent list|pause|mode`,
  and `runs tail`.

#### IPC, memory, schedules, and skills (Slice 2)

- NDJSON over Unix domain sockets with `0600` socket permissions, 1 MiB line
  limit, timeout handling, and stale-socket protection.
- Ephemeral run tokens kept in memory and revoked when the run ends.
- FTS5 memory search with entity scope, TTL expiry, confidence validation, and
  automatic top-5 memory injection into prompts.
- One-shot and cron schedules in UTC (5, 6, or 7 fields) with deduplication,
  wakeup-depth limits, and atomic firing.
- Structured run completion via `kairo run finish`.
- Embedded always-on, approval-brief, and memory-hygiene skills with an
  on-demand catalog and a `<untrusted_event_data>` boundary.

#### Shims, policy, vault, and approvals (Slice 3)

- Multi-call binary routing by `argv[0]` with private tool shims.
- Fail-closed policy engine with five modes, token/glob matching, `always_ask`,
  and per-rule rate limits.
- Encrypted vault using Argon2id and ChaCha20-Poly1305 with AAD, `0600`
  permissions, atomic writes, `flock`, and zeroization.
- Vault-backed tool secrets with generic-interpreter and symlink protection.
- Immutable SHA-256 tool approvals with claim-time revalidation.
- Lifecycle hooks over HTTP POST or operator shell commands.
- Tool output truncation with spillover in `<workspace>/.kairo-output/`.
- Commands: `vault`, `approvals`, `mem`, `schedule`, and `run finish`.

#### Triage, circuit breakers, and hygiene (Slice 4)

- OpenAI-compatible HTTP runner with token/cost accounting.
- Two-layer triage: deterministic prefilter plus a cheap model, with
  `ignore`, `defer`, `execute_fast`, and `escalate` decisions.
- Budget circuit breakers per run and per day, wakeup-chain limits, entity
  cooldowns, retry limits, and lifecycle hooks.
- Memory hygiene with TTL archiving, duplicate consolidation, entity-safe
  merging, a 20-item merged limit, and `on_digest_ready`.
- Commands: `hygiene run`.
- Cron scheduling for hygiene cycles.

#### Hardening, observability, and release prep (Slice 5)

- Process groups via `setsid`, with `killpg` on timeout, cancellation, panic, and
  normal leader exit; background grandchildren and pipe holders are cleaned up.
- Conditional Linux Landlock ABI V3 sandbox prepared before `fork`, with
  filesystem rules for system paths, skills, workspace, run temp, and
  `/dev/null`; graceful fallback on unsupported kernels.
- `kairo cost report [--days N] [--agent ID]` with per-stage aggregates and a
  `TOTAL` row.
- Structured tracing with a `kairo_run` span carrying `run_id` and `agent_id`;
  `log_format = "json"` or compact output, always on stderr.
- Admin command gate based on `KAIRO_RUN_TOKEN` presence, including empty.
- Production templates for systemd and launchd, with hardening and dedicated
  user guidance.
- Complete `examples/growth-ops` agent and skill.
- Stress and security suite covering process-tree cleanup, entity concurrency,
  crash recovery, rate-limit races, prompt injection, admin escapes, cost
  reporting, and example configuration validation.
- Documentation: architecture, configuration, security, CLI reference,
  deployment, contributing, security policy, code of conduct, and this
  changelog.
- MIT license.

#### Session-First runtime (F6)

- New optional `[session]` block in `agent.toml` with
  `delivery = "pull" | "wake" | "cli"`, `wake_cmd`, `wake_cooldown_secs`
  (default `10`), and `lease_secs` (default `300`, minimum `10`).
- `[runner]` is now optional and required only for `delivery = "cli"`.
  Configurations without `[session]` keep working: `cli` when `[runner]` is
  present, `pull` otherwise.
- `kairo init` now generates `[session] delivery = "pull"`.
- `kairo next --agent <id> [--json]`: non-blocking claim of the next ready
  event. It prints `NO_EVENTS` and exits 0 when the queue is empty; otherwise it
  claims the event, writes the session token (`0600`) to
  `<home>/sessions/<id>.token`, and prints the run id, agent, lease, and prompt.
- `kairo wait --agent <id> [--timeout <DUR>] [--json]`: blocking wait for a
  ready event or timer (default 60 s, maximum 3600 s), returning `NO_EVENTS` and
  exit 0 on timeout.
- `kairo exec [--agent <id>] -- <tool> [args...]`: explicit tool execution
  through the daemon policy engine, vault, rate limits, and SHA-256 approvals,
  with the same exit codes as tool shims (`0`-`255` from the tool, `75`
  approval pending, `126` policy denied, `124` unknown on timeout). No PATH
  shims and no `claude -p`.
- `kairo run heartbeat [--agent <id>]`: explicit renewal of the active session
  lease.
- `--agent <id>` support in `kairo mem query|put`,
  `kairo schedule add|cancel|list`, and `kairo run finish`, resolving
  `<home>/sessions/<id>.token` when `KAIRO_RUN_TOKEN` is not set. An explicit
  `KAIRO_RUN_TOKEN` always wins and blocks `next`, `wait`, and admin commands.
- Any session IPC renews the lease automatically. In a session,
  `kairo run finish` completes the run in SQLite immediately, releases the
  entity lock, removes the token file, and reports `more_events`.
- Push wake (`delivery = "wake"`) runs an operator `wake_cmd` only when a
  triaged event is ready, the agent is not paused, no session run is active, and
  the cooldown has elapsed. Only `{{agent_id}}` is substituted; event metadata
  travels through environment variables and stdin JSON, with a 15-second
  timeout, a cleared environment, and process-group cleanup.
- Schema migration v3 adds the `triaged` event flag and the
  `idx_events_ready (agent_id, status, triaged, available_at, priority DESC)`
  index. The daemon triages pending events for every agent before they become
  claimable.
- Documentation rewritten around the Session-First flow, with the headless
  `cli` mode documented as the optional path.

#### Declarative proactive schedules (F7)

- New repeatable `[[schedules]]` block in `agent.toml` with `id`, `cron`,
  `event_type`, optional `entity`, `reason`, `payload_json`, and `enabled`
  (default `true`).
- The daemon syncs config schedules at startup with deterministic
  `cfg:<agent_id>:<schedule_id>` IDs and `wakeup_depth = 0`. Sync is
  idempotent: unchanged entries keep `next_run_at`, and new, cron-changed, or
  re-enabled entries get a new one.
- Removing an entry and restarting disables (`enabled = 0`) only that `cfg:*`
  schedule; `sch_*` schedules created by the agent are preserved.
- `kairo schedule cancel` rejects `cfg:*` IDs with `forbidden`, so an agent
  cannot silence a proactive pulse configured by the operator.
- Validation covers schedule IDs (`1..=64`, `[A-Za-z0-9_-]`, unique ignoring
  case), cron expressions (5/6/7 UTC fields), non-empty event types, and
  `payload_json` (valid JSON, at most 16 KiB).
- `examples/growth-ops` ships a `daily-pipeline-check` weekday pulse.

### Security

- No shell for external tools; hooks, triage prefilter, and
  `session.wake_cmd` are explicit operator-configured exceptions.
- `env_clear()` and restricted `PATH` shims for every headless run.
- Session tokens stored in `<home>/sessions/` (`0700`) with `0600` files,
  outside the Landlock policy of sandboxed `cli` runs.
- Wake payloads never interpolate untrusted event fields into `/bin/sh -c`;
  metadata reaches the command through environment variables and stdin JSON.
- Escaped untrusted event boundaries in all model prompts.
- Process-group isolation and Linux Landlock filesystem confinement for `cli`
  runs.
- Honest same-UID limitation documented for macOS, live sessions, and kernels
  without Landlock.
