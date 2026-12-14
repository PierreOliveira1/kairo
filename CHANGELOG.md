# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-14

Kairo handles bursts and mid-run updates without restarting a session. Events
for the same entity coalesce into one run, and high-priority events can steer an
active run through `kairo inbox`.

### Added

#### Burst coalescing

- `[session].coalesce_max_events` in `agent.toml` (default `10`, range
  `1..=50`).
- `kairo next` and `kairo wait` claim the primary event plus up to
  `coalesce_max_events - 1` additional events for the same `(agent, entity)`.
- The Partner Context Brief lists companions under
  `# Additional Queued Events (N)`, with every payload inside the escaped
  untrusted event boundary.
- `kairo run finish` closes the whole burst atomically. A crash or lease expiry
  returns every event to `pending`.
- Global events (no entity) are claimed one at a time and are not coalesced;
  `kairo inbox` can still absorb them.

#### Mid-run live steering

- `[session].steer_enabled` (default `true`) and
  `[session].steer_min_priority` (default `80`).
- A high-priority event (`priority >= steer_min_priority`) that arrives during
  an active run is marked with `steered_at` and triggers a steer wake instead of
  waiting for the run to end.
- Wake commands receive `KAIRO_WAKE_MODE=wake` for a normal wake and
  `KAIRO_WAKE_MODE=steer` for a steer wake; the stdin JSON carries the same
  `"mode"`.
- `kairo wake-driver opencode` uses `"delivery": "steer"` when the mode is
  `steer`, injecting the notice before the next model call and instructing the
  session to run `kairo inbox`.
- `kairo inbox --agent <id> [--json]` (IPC `DrainInbox`) absorbs pending events
  for the same entity or free entities into the active run, without taking locks
  held by another run. It returns escaped untrusted event blocks or `NO_EVENTS`.
- Absorbed events close atomically with `kairo run finish`; a failed or expired
  run returns them to `pending`.

#### Storage

- SQLite schema v5 adds `events.claimed_by_run` and `events.steered_at`, plus
  `idx_events_claimed_run`.

#### Documentation

- Documented burst coalescing, steer wakes, `kairo inbox`, `DrainInbox`, and the
  v5 queue schema across the README, architecture, configuration, CLI, security,
  and skills.

## [0.3.0] - 2026-12-14

Kairo becomes a generic multi-agent event router. Global sources poll shared
channels in the daemon and emit NDJSON events for any number of agents, with a
durable cursor committed atomically with the events it produced.

### Added

#### Global event sources

- `[[sources]]` entries in `config.toml` with `id`, `cmd`, `every` (minimum
  `5s`), and `enabled`.
- Sources are global, not owned by one agent. One source can route events to many
  agents by setting `agent` on each event line.
- `kairo source add`, `kairo source remove`, and `kairo source list`; config
  sources use deterministic `cfg:<id>` IDs and hot-reload on `ReloadAgents`.
- Source NDJSON protocol on stdout:
  - event lines such as
    `{"agent":"<id>","type":"<event_type>","entity":"...","dedup":"...","priority":80,"payload":{...}}`;
  - an optional cursor directive `{"cursor":"..."}` persisted in SQLite in the
    same transaction as the emitted events.
- Up to 100 event lines per run, a 16 KiB payload per event, and a 4 KiB cursor.
  A cursor directive after the 100th event is ignored so the cursor never skips
  discarded events; emit at most 100 events per run or a `{"cursor": ...}` line
  after each batch.
- A 256 KiB stdout bound; stdout above that is truncated and the whole run is
  discarded as a failure, with zero events emitted and the cursor preserved.
- A non-zero exit discards all events and does not advance the cursor. Unknown
  agent IDs are ignored with a warning.
- `source list` is available over IPC inside a run; `source add` and
  `source remove` are operator commands and are blocked while `KAIRO_RUN_TOKEN`
  is present.
- Source commands are the fifth operator shell exception: `env_clear()` with
  `PATH`, `HOME`, `LANG`, `KAIRO_HOME`, `KAIRO_SOURCE_ID`, and
  `KAIRO_SOURCE_CURSOR`, plus `{"source_id","cursor"}` on stdin, a 30-second
  timeout, a dedicated process group, and bounded stdout.

#### Storage

- SQLite schema v4 with ten regular tables plus the `memories_fts` index; the
  new `sources` table stores source definitions, cursors, and schedule state,
  with `idx_sources_due`.
- Source cursors and emitted events commit atomically, so a crash cannot advance
  past events that were not enqueued.

#### Documentation

- Clear distinction between `[[watchers]]` (1-to-1, owned by one agent, watches
  output changes) and `[[sources]]` (1-to-N, global, routes NDJSON to multiple
  agents with a persisted cursor).

## [0.2.0] - 2026-12-14

Kairo becomes an organic and spontaneous autonomy partner. Any live harness can
run any role through `ROLE.md`, with local-time rhythm, ambient watchers,
persistent threads, zero-config wake, and a smart session lease.

### Added

#### Partner runtime

- Partner Context Brief on `kairo next`, `kairo wait`, and `kairo attach` with
  `# Now`, `# Role`, `# Open Threads`, `# Recent Memories`,
  `# Active Watchers & Rhythm`, `# Skill Catalog`, and `# Event`.
- Persistent threads with `kairo thread add|update|close|list`, carrying goals,
  blockers, priorities, notes, and next steps across wakes and sessions.
- Smart silence guidance for organic check-ins: update state quietly and finish
  with an all-clear summary when nothing needs human attention.
- Generic partner roles: the same runtime supports engineering, production
  ops/SRE, growth, research, support, or any other mission described in
  `ROLE.md`.

#### Organic time and rhythm

- `timezone = "local"` by default for new agents, with `"local"`, `"UTC"`, or
  fixed offsets such as `"+01:00"`.
- Composite durations such as `1h30m`, `2d4h`, and `45m`.
- Human scheduling with `kairo schedule add --in 1h30m`, `--at "14:30"`,
  `--at "tomorrow 09:15"`, `--between "09:00..12:00"`, or `--cron`.
- Declarative `[[schedules]]` with exactly one of `cron`, `every`
  (`"45m..90m"`), or `window` (`"09:00-12:00"`), plus `active_hours`, `days`,
  and per-schedule `timezone`.
- `kairo schedule list` prints readable local times with offsets and relative
  hints.

#### Ambient watchers

- `[[watchers]]` in `agent.toml` with `id`, `cmd`, `every`,
  `mode = "on_change" | "non_empty"`, `event_type`, `entity`, `reason`,
  `active_hours`, `emit_initial`, and `enabled`.
- `kairo watch add|remove|list`; watchers cost zero tokens while idle and emit
  only on a real change or a non-empty result.
- Operator-controlled watcher commands with `env_clear()`, a 15-second timeout,
  a dedicated process group, and a 16 KiB stdout cap.
- `watch add` and `watch remove` are blocked by the admin gate while
  `KAIRO_RUN_TOKEN` is present; `watch list` is read-only.

#### Zero-config wake and smart lease

- `kairo attach` detects OpenCode and tmux and configures push wake through the
  built-in `kairo wake-driver`, with `pull` and `--wake-cmd` fallbacks.
- The default session lease is 1800 seconds, and the daemon renews it
  automatically while the attached session PID is alive.
- `kairo run heartbeat` remains available for explicit renewals but is no longer
  a required manual ceremony.

#### Install and upgrade

- `install.sh` now runs `kairo install` after installing the binary, unless
  `KAIRO_SKIP_SKILL_INSTALL=1` is set.
- `kairo install --client claude|codex|antigravity|opencode|agents|all`
  installs the skill in Claude Code, Codex, Antigravity, OpenCode, and the
  universal `~/.agents/skills` directory.
- `kairo upgrade` refreshes installed skills after a real upgrade.

#### Storage

- SQLite schema v3 with nine regular tables plus the `memories_fts` index:
  `events`, `entity_locks`, `runs`, `memories`, `schedules`,
  `agent_overrides`, `session_attachments`, `threads`, and `watchers`.
- Schedules store a structured `spec_json` alongside `cron_expr`, so cron,
  every, and window rhythms survive migrations.
- Watchers persist their last hash, excerpt, check time, and next check in
  SQLite; threads persist status, priority, entity, notes, and next step.

## [0.1.0] - 2026-12-13

First public release. Kairo is a lean, always-on autonomy kernel for live AI
agent sessions, built on Rust and SQLite. It does not run the agent's harness or
proxy its tools: the harness keeps its own tools and credentials, and Kairo
supplies the durable queue, leases, schedules, budgets, and memory. Kairo only
calls an optional model for cheap triage and memory hygiene.

### Added

#### Kernel and storage

- Four-crate workspace: `kairo-core`, `kairo-db`, `kairo-ipc`, and `kairo-cli`.
- SQLite storage with WAL, FTS5, foreign keys, `busy_timeout`, and a dedicated
  single-writer actor over a bounded `mpsc` channel.
- Schema with seven tables: `events` (with the `triaged` flag and ready index),
  `entity_locks`, `runs`, `memories` (plus the `memories_fts` index and its
  triggers), `schedules`, `agent_overrides`, and `session_attachments`.
- Declarative `config.toml` and `agent.toml` loading with strict validation.
- Cron and duration helpers with 5/6/7-field UTC expressions and Unix OR
  semantics for restricted day-of-month/day-of-week fields.

#### Session runtime

- `kairo next --agent <id> [--json]`: non-blocking claim of the next ready
  event, with a `0600` session token in `<home>/sessions/<id>.token`.
- `kairo wait --agent <id> [--timeout <DUR>] [--json]`: blocking claim with a
  configurable timeout and `NO_EVENTS` on expiry.
- `session.lease_secs` from `10` to `86400` seconds (default `300`), renewed by
  every session call and explicitly by `kairo run heartbeat`.
- `kairo run finish` completes the run in SQLite immediately, releases the
  entity lock, removes the token file, and reports `more_events`.
- `active_run_exists` protection: a session must close its previous run before
  claiming another event.
- Push wake (`delivery = "wake"`) with an asynchronous operator command, at most
  one wake in flight per agent, a 15-second cap, `{{agent_id}}` substitution,
  metadata through `KAIRO_*` environment variables and stdin JSON, and a
  cleared environment.

#### Proactive schedules

- Repeatable `[[schedules]]` blocks in `agent.toml` with `id`, `cron`,
  `event_type`, optional `entity`, `reason`, `payload_json`, and `enabled`.
- Idempotent daemon sync with deterministic `cfg:<agent_id>:<schedule_id>` IDs
  and `wakeup_depth = 0`.
- Removing a config schedule (or an agent) disables only its `cfg:*` rows;
  `sch_*` schedules created by the agent are preserved.
- `kairo schedule cancel` rejects `cfg:*` IDs with `forbidden`.

#### Triage and memory hygiene

- Deterministic prefilter plus an optional OpenAI-compatible model for triage,
  configured by `[llm]` and `[triage]`.
- Circuit breakers for daily budgets, wakeup-chain depth, entity cooldowns, and
  retries.
- FTS5 memory search with entity scope, TTL expiry, confidence validation, and
  automatic recent-memory injection into prompts.
- Memory hygiene with TTL archiving, duplicate consolidation, a merged-item
  limit, and entity-safe merging that never leaks entity memories into global
  memory.
- Lifecycle hooks for escalation, budget exhaustion, run failure, and digest
  readiness, over HTTP POST or operator shell commands.

#### Conversational onboarding and live presence (F9)

- `kairo install [--client claude|agents|all] [--dir <PATH>]` installs the
  conversational skill in `~/.claude/skills/kairo/SKILL.md` and
  `~/.agents/skills/kairo/SKILL.md`, and initializes the home idempotently.
- `kairo daemon start --background`, `kairo daemon status`, and
  `kairo daemon stop`; stop sends `Shutdown` over IPC and is blocked while
  `KAIRO_RUN_TOKEN` is present.
- `kairo agent create` writes `agent.toml`, the workspace, and an optional
  `ROLE.md`, with `require_attach = true` by default and `--always-on` to opt
  out. It sends `ReloadAgents` so the daemon picks the agent up without a
  restart.
- `kairo agent role` shows or replaces `agents/<id>/ROLE.md`. The role is
  injected as `# Role` in the prompt and returned by `kairo attach`.
- `kairo agent delete` removes the agent, detaches presence, sends
  `ReloadAgents`, and disables orphan `cfg:*` schedules.
- `kairo agent list` reports `ID STATUS PENDING LAST_RUN ROLE`, with status
  `online`, `offline`, `active`, or `paused`.
- `kairo attach` registers a live session PID in `session_attachments` and
  returns `ROLE.md`, the last 5 runs, the top 10 recent memories, active
  schedules, and pending events. `kairo detach` removes the attachment.
- When the host PID exits, the daemon removes the attachment automatically. An
  agent with `require_attach = true` becomes `offline`: wakes are suppressed,
  cron pulses advance without enqueueing events, and external events stay queued
  until the next attach. An always-on agent remains `active`.
- `session.require_attach` defaults to `false` in hand-written files and `true`
  for agents created by `kairo agent create`.
- Hot reload: `ReloadAgents` reloads `agents/*/agent.toml` and resyncs
  `[[schedules]]` without restarting the daemon.

#### CLI

- Commands: `init`, `install`, `daemon start [--once] [--background]`,
  `daemon status`, `daemon stop`, `emit`, `next`, `wait`, `mem query|put`,
  `schedule add|cancel|list`, `run heartbeat|finish`,
  `agent create|role|delete|list|pause|resume`, `attach`, `detach`,
  `runs tail`, `hygiene run`, `cost report`, and `upgrade`.
- `kairo agent pause|resume` persists an agent mode override in SQLite.
- `kairo runs tail` and `kairo cost report` expose tokens, cost, and stage
  totals.

#### Distribution and upgrades

- `install.sh` one-liner for macOS arm64/x86_64 and Linux x86_64/aarch64. It
  downloads `kairo-<tag>-<target>.tar.gz`, verifies the SHA-256 checksum from
  `checksums.txt`, and installs to `~/.local/bin` (override with
  `KAIRO_INSTALL_DIR`).
- `kairo upgrade [--check] [--version <TAG>]` downloads the matching release
  asset, verifies its SHA-256 checksum, and replaces the binary. It is blocked
  by the admin gate while `KAIRO_RUN_TOKEN` is present.
- GitHub Actions release workflow builds the four targets, packages
  `kairo-<tag>-<target>.tar.gz`, generates `checksums.txt`, and publishes the
  GitHub Release with generated notes.

#### Deployment and documentation

- Production templates for systemd and launchd with hardening and dedicated
  user guidance.
- Complete `examples/growth-ops` agent and skill.
- Documentation for architecture, configuration, security, the CLI, deployment,
  contributing, the security model, and this changelog.
- MIT license.

### Security

- Untrusted event and model output are escaped inside an
  `<untrusted_event_data>` boundary and treated as data, never instructions.
- Session tokens are `0600` inside a `0700` directory, reject symlinks and loose
  permissions, and are never printed by `kairo next` or `kairo wait`.
- Admin commands are blocked while `KAIRO_RUN_TOKEN` is present in the
  environment.
- Workspaces cannot contain `..`, overlap the Kairo home, or overlap the
  sessions and agents directories.
- Only `session.wake_cmd`, hook shell targets, and `triage.prefilter_cmd` run
  through `/bin/sh -c`; they use a cleared environment, their own process
  groups, and a 15-second cap, and never interpolate untrusted event data.
- Config schedules are protected from agent cancellation.
- `install.sh` and `kairo upgrade` verify the SHA-256 checksum before installing
  or replacing the binary, and `kairo upgrade` is blocked by the admin gate
  while `KAIRO_RUN_TOKEN` is present.
- Kairo does not sandbox the harness; tool permissions and credentials remain
  with the harness and dedicated CLIs. This limit is documented explicitly.
