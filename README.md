# Kairo

Kairo is a lean autonomy kernel for AI agents, written in Rust on top of SQLite
(WAL/FTS5). It turns any live harness session into an autonomous partner with a
durable queue, burst coalescing, live steering, organic rhythm, ambient watchers,
global event sources, persistent threads, budgets, and durable memory, while the
harness keeps doing what it does best: calling its own models, tools, and CLIs.

Kairo is **not a harness and not a tool proxy**. It does not run the agent's
coding session or wrap its tools. The agent runs in Claude Code, OpenCode, Codex,
Antigravity, Maestri, tmux, or any other live terminal, and calls `pandora`,
`gh`, `git`, or any CLI/MCP directly in that harness. Kairo only calls an
optional model for cheap triage and memory hygiene. Everything else is queue,
lease, rhythm, watcher, source, thread, budget, and memory correctness.

A Kairo agent is not tied to one job title. A `ROLE.md` can describe a Scrum
Master, a production ops/SRE partner, a growth partner, a researcher, a support
lead, or any other role. The examples in this repository are examples, not the
product boundary.

## Install

### One command: binary plus skill

```bash
curl -fsSL https://raw.githubusercontent.com/PierreOliveira1/kairo/main/install.sh | sh
```

The installer detects macOS or Linux and arm64 or x86_64, downloads the matching
release asset, verifies its SHA-256 checksum from `checksums.txt`, installs
`kairo` to `~/.local/bin`, and then runs `kairo install` automatically.

That final step installs the conversational skill for Claude Code, Codex,
Antigravity, OpenCode, and the universal `~/.agents/skills` directory, and
initializes `~/.kairo/` idempotently. Set `KAIRO_SKIP_SKILL_INSTALL=1` to skip
the skill step, override the binary destination with `KAIRO_INSTALL_DIR`, or pin
a release with `KAIRO_VERSION=v0.4.0`.

### Cargo from git

```bash
cargo install --git https://github.com/PierreOliveira1/kairo.git kairo-cli
kairo install
```

### From source

```bash
git clone https://github.com/PierreOliveira1/kairo.git
cd kairo
cargo install --path crates/kairo-cli
kairo install
```

### Install or refresh the skill only

```bash
kairo install                              # all clients
kairo install --client claude              # Claude Code
kairo install --client codex               # Codex
kairo install --client antigravity         # Antigravity
kairo install --client opencode            # OpenCode
kairo install --client agents              # ~/.agents/skills
kairo install --dir /custom/root           # custom root
```

Keep the binary and the installed skills current with:

```bash
kairo upgrade --check                 # report whether a newer release exists
kairo upgrade                         # install the latest release and refresh skills
kairo upgrade --version v0.4.0        # install a specific release
```

`kairo upgrade` verifies the release checksum before replacing the binary and
refreshes the installed skills after a real upgrade.

## Quickstart

1. Install the binary and the skill:

   ```bash
   curl -fsSL https://raw.githubusercontent.com/PierreOliveira1/kairo/main/install.sh | sh
   kairo daemon start --background
   ```

2. Open Claude Code, Codex, Antigravity, OpenCode, or another harness and ask for
   a partner in plain language, for example:

   > Create an SRE partner that watches production health and tells me only when
   > something changes.

   The skill asks for the mission, what to observe, and the rhythm, then runs
   `kairo agent create`, writes a `ROLE.md`, adds watchers and threads, and runs
   `kairo attach`.

3. Let the partner work. It reads the Partner Context Brief, acts with its own
   tools, keeps threads and memories current, and stays quiet when everything is
   healthy.

4. Close the session. The agent goes `offline`: pulses and watchers pause, while
   external events stay queued. Reopen any session later and run
   `kairo agent list` plus `kairo attach <id>` to resume exactly where it stopped.

## How it works

1. `kairo attach <id>` registers a live session PID, resolves the wake channel
   (`--wake-cmd`, config, or auto-detection), and returns the Partner Context
   Brief.
2. `kairo emit`, a declarative schedule, an ambient watcher, or a global event
   source enqueues an event.
3. The daemon triages the event and marks it ready for the agent.
4. The live session claims the primary event, plus any same-entity burst events,
   with `kairo next` or `kairo wait`.
5. While the run is active, a high-priority event can trigger a steer wake; the
   session runs `kairo inbox` to absorb it without restarting the run.
6. The session does the work with its own tools, updates threads and memories,
   and reports back with `kairo run finish`, which closes every event claimed by
   the run.
7. The daemon keeps the queue, lease, rhythm, watcher, source, thread, budget,
   and memory state durable.

The queue, leases, schedules, watchers, sources, threads, and memories live in
one SQLite database owned by a single daemon. Sessions never write SQLite
directly.

## Features

- **Any autonomous partner:** create a partner for engineering, operations,
  growth, research, support, or any other role. `ROLE.md` supplies identity,
  judgment, initiative, and limits; Kairo supplies the durable runtime.
- **One-command onboarding:** `install.sh` installs the binary and the skill, and
  `kairo install` refreshes the skill across Claude Code, Codex, Antigravity,
  OpenCode, and `~/.agents/skills`.
- **Organic rhythm:** `kairo agent create` uses local time by default, with
  composite durations such as `1h30m` or `2d4h`, and declarative
  `every`/`window` schedules with `active_hours` and `days`.
- **Ambient watchers:** per-agent commands that observe the real world every few
  minutes and wake that agent only on a real change or a non-empty result. Zero
  tokens while idle.
- **Global event sources:** shared channels that poll once and route NDJSON
  events to many agents, with a durable cursor. One source can feed several
  partners; this is the 1-to-N companion to 1-to-1 watchers.
- **Burst coalescing:** several events for the same entity are claimed together
  in one run under `# Additional Queued Events (N)`, so a rapid conversation does
  not become one run per message.
- **Mid-run live steering:** a high-priority event can wake an active run in
  steer mode; `kairo inbox` absorbs the update without canceling the work.
- **Persistent threads:** open goals, blockers, and follow-ups survive wakes,
  sessions, and daemon restarts. The Partner Context Brief carries them into
  every turn.
- **Auto-wake and smart lease:** `kairo attach` respects `--wake-cmd`, then a
  `delivery = "wake"` config command, then auto-detects OpenCode or tmux, and
  falls back to `pull`. The default session lease is 1800 seconds and the daemon
  keeps it alive while the attached PID lives, so no manual heartbeat ceremony
  is needed.
- **Smart silence:** on a calm organic check-in, the partner updates state and
  finishes quietly instead of sending noise.
- **Live presence:** an attachment is tied to the host session PID. Closing the
  session puts the agent `offline`; attaching again restores role, threads,
  memories, watchers, schedules, and pending events.
- **Hot reload:** agent create, delete, watch, source, and thread changes are
  picked up without restarting the daemon.
- **Durable memory:** FTS5 search, TTLs, per-entity scope, and a hygiene routine
  that consolidates duplicates without leaking entity data into global memory.
- **Cost control:** a daily budget, wakeup-chain limits, entity cooldowns, and a
  `kairo cost report` aggregate.
- **Optional cheap triage:** a deterministic prefilter plus an optional
  OpenAI-compatible model decide whether an event is worth a full session turn.
- **Harness-neutral:** Claude Code, OpenCode, Codex, Antigravity, Maestri, tmux,
  or a plain shell. Kairo only needs a process that can call the `kairo` CLI.
- **Self-upgrade:** `kairo upgrade` checks GitHub Releases, verifies the SHA-256
  checksum, replaces the binary, and refreshes the installed skills.

## Architecture

Kairo is four crates:

| Crate | Responsibility |
| --- | --- |
| `kairo-core` | Domain types, TOML configuration, time/rhythm, schedules, watchers, sources, IDs, errors |
| `kairo-db` | Single-writer SQLite actor, migrations, queue, leases, memories, schedules, watchers, sources, threads, costs |
| `kairo-ipc` | NDJSON protocol over a Unix domain socket |
| `kairo-cli` | `kairo` binary: CLI, daemon, sessions, triage, hygiene, hooks, source runner, wake driver |

The `kairo` binary is the operator and agent CLI. `kairo daemon start` runs the
long-lived daemon; every other subcommand talks to it over the Unix socket.

SQLite schema v5 has ten regular tables plus the `memories_fts` index:
`events`, `entity_locks`, `runs`, `memories`, `schedules`, `agent_overrides`,
`session_attachments`, `threads`, `watchers`, and `sources`. Schedules store a
structured `spec_json` alongside the compatibility `cron_expr`; sources store
their command, interval, enabled flag, and durable cursor. Events record
`claimed_by_run` for coalesced and inbox ownership and `steered_at` for mid-run
steering, with `idx_events_claimed_run` for run-scoped cleanup.

See [docs/architecture.md](docs/architecture.md) for the event flow, schema, IPC
protocol, burst coalescing, steering, rhythm, watcher, source, and lease
semantics.

## Requirements

- Rust stable (edition 2021).
- A Unix-like operating system (Linux or macOS). The IPC transport is a Unix
  domain socket.
- No system SQLite is required: SQLite is compiled in through the bundled
  `rusqlite` feature.

## Manual walkthrough

```bash
export KAIRO_HOME="$HOME/.kairo"
kairo init
kairo daemon start --background
```

`kairo init` creates the home layout, the SQLite database, a working
`config.toml`, and `agents/example/agent.toml`.

### Create a partner

```bash
kairo agent create sre-partner \
  --role "You are a production SRE partner. Watch health, errors, and deploy drift. Act on safe fixes; escalate risky changes." \
  --every "45m..90m" \
  --active-hours "08:30-20:00" \
  --timezone local

kairo watch add sre-partner \
  --id api-health \
  --cmd "curl -fsS https://api.example.com/health" \
  --every 5m \
  --mode on_change \
  --reason "Detect API health changes"

kairo attach sre-partner
```

`agent create` writes `agent.toml`, `workspaces/<id>/`, and `ROLE.md`, and sends
a hot reload to the daemon. The watcher runs in the daemon, costs zero tokens
while idle, and wakes the agent only when its output changes.

### Session rhythm

1. Optionally configure a model for cheap triage and memory hygiene. Kairo reads
   the API key from the daemon environment, not from a file it owns:

   ```bash
   export OPENAI_API_KEY='...'
   ```

   ```toml
   # config.toml
   [llm]
   base_url = "https://api.example.com/v1"
   api_key_env = "OPENAI_API_KEY"
   model = "gpt-4.1-mini"
   price_in_per_mtok = 0.4
   price_out_per_mtok = 1.6
   ```

2. Claim work from the live session:

   ```bash
   kairo next --agent sre-partner
   ```

   `next` prints the Partner Context Brief: `# Now`, `# Role`, `# Open Threads`,
   `# Recent Memories`, `# Active Watchers & Rhythm`, `# Skill Catalog`, and
   `# Event`. When nothing is ready it prints `NO_EVENTS`; use
   `kairo wait --agent sre-partner --timeout 5m` to block instead.

3. Work with your normal tools, then record durable state:

   ```bash
   gh pr list
   git status
   kairo thread add --agent sre-partner \
     --title "Stabilize checkout latency" \
     --priority high \
     --next-step "Compare p95 latency before and after the deploy"
   kairo thread update --agent sre-partner <thr_id> --status waiting \
     --next-step "Waiting for the deploy to finish"
   kairo mem put --agent sre-partner --kind fact "Checkout deploy finished at 14:20"
   kairo schedule add --agent sre-partner --in 20m --type deploy_check \
     --reason "Verify checkout latency after the deploy"
   ```

4. Finish the run:

   ```bash
   kairo run finish --agent sre-partner --status done --summary "Deploy verified"
   ```

   `run finish` completes the run in SQLite immediately, releases the entity
   lock, removes the session token, and prints
   `run_id=<id> status=done more_events=<n>`. If `more_events` is greater than
   zero, call `kairo next` again.

### Organic schedules and human time

Durations are composite: `45m`, `1h30m`, `2d4h`. Schedules can be one-shot or
rhythmic:

```bash
kairo schedule add --agent sre-partner --in 1h30m --type followup --reason "Check deploy"
kairo schedule add --agent sre-partner --at "14:30" --type followup --reason "Market open"
kairo schedule add --agent sre-partner --at "tomorrow 09:15" --type followup --reason "Morning review"
kairo schedule add --agent sre-partner --between "09:00..12:00" --type followup --reason "Business hours"
```

`kairo schedule list` prints local times with offsets and a relative hint, for
example `2026-12-14 14:30 +01:00 (in 1h30m)`.

Declarative schedules live in `agent.toml` and support exactly one of `cron`,
`every`, or `window`:

```toml
[[schedules]]
id = "ambient-checkin"
event_type = "partner_checkin"
every = "2h..4h"
active_hours = "09:00-19:00"
reason = "Review open threads and the real world"

[[schedules]]
id = "morning-focus"
event_type = "proactive_check"
window = "09:00-11:30"
days = "mon-fri"
reason = "Plan the day"
```

The daemon syncs each entry into SQLite with the deterministic ID
`cfg:<agent_id>:<schedule_id>` and `wakeup_depth = 0`, so the pulse does not
consume the agent's wakeup chain. Agent IPC cannot cancel a `cfg:*` schedule;
edit `agent.toml` and let the daemon resync.

`kairo agent create` writes `timezone = "local"` by default. In a hand-written or
migrated `agent.toml` that omits `agent.timezone`, `cron` keeps being evaluated
in **UTC** for backward compatibility, while `every`, `window`, `--at`, and
`--between` use the local timezone. Set `timezone = "local"` explicitly to make
cron schedules local too.

### Watchers: zero tokens while idle

Watchers are ambient commands owned by the operator. A watcher runs on its own
interval, compares output, and emits an event only when the configured mode
triggers:

```toml
[[watchers]]
id = "api-health"
cmd = "curl -fsS https://api.example.com/health"
every = "5m"
mode = "on_change"
reason = "Detect API health changes"
```

From a terminal:

```bash
kairo watch add sre-partner --cmd "gh pr list --json number,reviewDecision" \
  --every 5m --mode on_change --reason "New review state"
kairo watch list --agent sre-partner
kairo watch remove <watcher_id>
```

Watcher commands run through a controlled operator shell with `env_clear()`, a
15-second timeout, their own process group, and a 16 KiB stdout cap. `watch add`
and `watch remove` are operator commands and are blocked while
`KAIRO_RUN_TOKEN` is present; `watch list` is read-only. Watcher commands use
their own configuration or credential files, not secrets from the daemon
environment.

### Event sources: shared 1-to-N channels

A watcher belongs to one agent and answers "did this output change?". A source is
global: it polls a shared channel once and routes events to many agents by name.
Typical uses include a team inbox, a chat bot, an issue tracker, or any script
that can print NDJSON.

```toml
# config.toml
[[sources]]
id = "team-inbox"
cmd = "team-inbox drain --format ndjson"
every = "30s"
enabled = true
```

The same capability is available at runtime:

```bash
kairo source add --id ci-feed --cmd "ci-feed events" --every 30s
kairo source list
kairo source remove ci-feed
```

The source command prints one JSON object per line:

```json
{"agent":"sre-partner","type":"message","entity":"incident:42","dedup":"inbox:42","priority":80,"payload":{"text":"Deploy failed"}}
{"cursor":"2026-12-14T10:00:00Z"}
```

Event lines can target any configured agent; up to 100 events are accepted per
run with a 16 KiB payload each. A cursor directive after the 100th event is
ignored, so the cursor never skips discarded events; emit at most 100 events per
run or a `{"cursor": ...}` line after each batch. The optional cursor is at most
4 KiB and is committed to SQLite in the same transaction as the events. A
non-zero exit discards the run and does not advance the cursor. If stdout exceeds
256 KiB, it is truncated and the whole run is discarded as a failure: zero events
are emitted and the cursor is preserved. Unknown agents are ignored with a
warning.

Source commands run through a controlled operator shell with `env_clear()` and
receive `PATH`, `HOME`, `LANG`, `KAIRO_HOME`, `KAIRO_SOURCE_ID`,
`KAIRO_SOURCE_CURSOR`, plus `{"source_id","cursor"}` on stdin. They have a
30-second timeout, their own process group, and a 256 KiB stdout cap.

Sources declared in `config.toml` use `cfg:<id>` IDs; `kairo source remove`
refuses those, and `source add`/`source remove` are blocked while
`KAIRO_RUN_TOKEN` is present.

### Threads: working state that survives

Threads are the partner's open loop:

```bash
kairo thread add --agent sre-partner --title "Reduce checkout errors" \
  --priority high --notes "Started after the 14:00 deploy"
kairo thread update --agent sre-partner <thr_id> --status blocked \
  --next-step "Waiting for the database team"
kairo thread close --agent sre-partner <thr_id>
kairo thread list --agent sre-partner
```

Open threads appear in every Partner Context Brief, so the partner never loses
the plot between wakes.

### Push wake and smart lease

`kairo attach` chooses the wake channel in this order:

1. `--wake-cmd` on the attach command;
2. a `session.wake_cmd` already configured in `agent.toml` with
   `delivery = "wake"` (`wake=config`);
3. auto-detection of OpenCode through `OPENCODE_SESSION_ID` or a single session
   in the current directory, or tmux (`wake=auto(...)`);
4. otherwise `wake=pull`, and the session uses `kairo wait`.

The selected channel is stored on the attachment and can use the built-in
`kairo wake-driver` without a shell. The default session lease is 1800 seconds.
The daemon renews it automatically while the attached session PID is alive.
`kairo run heartbeat` still exists for explicit renewals, but it is not a
required ceremony during long tasks.

### Burst coalescing and live steering

When several events for the same `(agent, entity)` are ready before a claim,
`kairo next` and `kairo wait` return the primary event plus up to
`coalesce_max_events - 1` companions in one run. The brief lists them under
`# Additional Queued Events (N)`, with every payload inside the escaped untrusted
boundary. `kairo run finish` closes the whole burst atomically; a crash or lease
expiry returns every event to `pending`.

Global events (no entity) are claimed one at a time and are not coalesced;
`kairo inbox` can still absorb them.

Each agent tunes this in `agent.toml`:

```toml
[session]
coalesce_max_events = 10
steer_enabled = true
steer_min_priority = 80
```

Defaults are `coalesce_max_events = 10` (range `1..=50`), `steer_enabled = true`,
and `steer_min_priority = 80`. With steering enabled, an event whose priority is
at least `steer_min_priority` and that arrives during an active run marks the
event with `steered_at` and sends a steer wake. Wake commands receive
`KAIRO_WAKE_MODE=steer` and `"mode":"steer"` on stdin; normal wakes use `wake`.
The OpenCode wake driver uses `"delivery":"steer"` to inject the notice before
the next model call and points the session at `kairo inbox`.

```bash
kairo inbox --agent <id>
```

`kairo inbox` absorbs pending events for the same entity or free entities into
the current run without taking locks from another run. It prints escaped
untrusted-event blocks or `NO_EVENTS`, and every absorbed event closes with
`kairo run finish`.

### Presence and resume

`kairo attach <id>` binds the agent to the host session PID (detected
automatically, or passed with `--pid`) and returns the Partner Context Brief plus
role, threads, memories, watchers, schedules, and pending events.

`kairo detach <id>` removes the attachment explicitly. If the host process exits,
the daemon detects it with a liveness check and detaches automatically. While
the agent is offline, external events stay queued, and pulses and watchers pause
without accumulating stale events.

## Configuration

Configuration lives in the Kairo home:

- `config.toml` for daemon behavior, the optional model used by triage and
  memory hygiene, and global `[[sources]]`.
- `agents/<id>/agent.toml` for identity, timezone, session delivery, burst
  coalescing, live steering, budgets, triage, schedules, watchers, and hooks.
- `agents/<id>/ROLE.md` for the partner's role text, injected as `# Role` and
  returned by `kairo attach`.

`kairo agent create` writes all three pieces (agent, workspace, and optional
role). `kairo agent role` shows or updates the role. `session.require_attach`
decides whether the agent waits for a live attachment; `kairo agent create`
defaults it to `true` and `--always-on` sets it to `false`.

`timezone` defaults to `local` for new agents and accepts `"local"`, `"UTC"`, or
an offset such as `"+01:00"`. A hand-written or migrated file that omits it
keeps `cron` in UTC for backward compatibility, while `every`, `window`,
`--at`, and `--between` use local time.

Kairo never stores model keys. `[llm].api_key_env` names an environment variable
that the daemon reads from its own environment; the name must not start with
`KAIRO_`.

See [docs/configuration.md](docs/configuration.md) for every key, default, and
validation rule.

## Agent status and modes

`kairo agent list` shows one status per agent: `online`, `offline`, `active`, or
`paused`.

| Status | Meaning |
| --- | --- |
| `online` | A live session is attached with `kairo attach`. |
| `offline` | `require_attach = true` and no live session is attached. Wakes, pulses, and watchers are paused. |
| `active` | Always-on agent (`require_attach = false`) without a live attachment. |
| `paused` | Mode `paused`; no work is released. |

`kairo agent pause <id>` and `kairo agent resume <id>` persist the mode override
in SQLite.

## Security model

Kairo is deliberately small. Its job is queue, lease, rhythm, watcher, source,
thread, budget, and memory correctness for a live session; it does not try to be
the harness.

- **No harness sandbox.** Kairo does not confine the agent's filesystem,
  network, or tools. Tool permissions and credentials belong to the harness and
  to dedicated CLIs such as `pandora`. Run the daemon as a dedicated user when
  you need separation.
- **Untrusted event boundary.** Event payloads, coalesced events, inbox events,
  and model output are wrapped in an escaped `<untrusted_event_data>` block and
  treated as data, never instructions.
- **Session tokens.** `kairo next` writes the active run token to
  `<home>/sessions/<agent>.token` (`0600`, directory `0700`). Loose permissions
  and symlinks are rejected; the token is never printed by `next` or `wait`.
  An explicit `KAIRO_RUN_TOKEN` always wins and blocks admin commands.
- **Live presence.** `kairo attach` records the host PID; when the session dies,
  the daemon removes the attachment. Agents with `require_attach = true` then
  stop wakes, pulses, and watchers.
- **Workspace containment.** A workspace cannot contain `..`, be the Kairo home
  or an ancestor of it, or overlap `<home>/sessions` or `<home>/agents`.
- **Operator shell commands.** `session.wake_cmd`, hook shell targets,
  `triage.prefilter_cmd`, watcher commands, and source commands are the only
  `/bin/sh -c` exceptions. They run with a cleared environment, their own process
  groups, and a short timeout; watcher stdout is capped at 16 KiB and source
  stdout at 256 KiB, and event data is never interpolated into the command.
- **Source operator boundary.** `source add` and `source remove` are blocked
  while `KAIRO_RUN_TOKEN` is present; `source list` is read-only. Source output is
  untrusted NDJSON and becomes event payload data.
- **Wake driver.** The built-in `kairo wake-driver` runs without a shell, using
  direct argv and a cleared environment. It receives
  `KAIRO_WAKE_MODE=wake|steer`; in OpenCode steer mode it uses
  `"delivery":"steer"` to inject before the next model call.
- **Steering and inbox boundary.** A steer wake only notifies an active run; it
  never claims or closes work. `kairo inbox` (`DrainInbox`) is authenticated by
  the active run token, escapes every event inside `<untrusted_event_data>`, and
  only absorbs same-entity or free-entity events. It never takes an entity lock
  held by another run, and absorbed events close atomically with
  `kairo run finish`.
- **Proactive schedule protection.** Agent IPC cannot cancel `cfg:*` schedules.
- **Circuit breakers.** Daily budgets, wakeup-chain limits, entity cooldowns,
  and retry limits stop runaway loops.
- **Memory hygiene.** Consolidation preserves entity scope and never merges
  entity memories into global memory.

Read the full threat model and honest limits in
[docs/security.md](docs/security.md).

## Observability

- `log_format = "json"` in `config.toml` emits structured logs to **stderr**;
  `"pretty"` selects the compact human format. Each run is inside a `kairo_run`
  span with `run_id` and `agent_id`.
- `kairo runs tail` lists recent executions with tokens and cost.
- `kairo cost report [--days N] [--agent ID]` aggregates runs by agent and stage
  (`triage`, `execute`, `hygiene`) and prints a `TOTAL` row.
- `kairo thread list` and `kairo watch list` show persistent working state and
  ambient observation.
- `kairo source list` shows global event sources, their cursor state, and the
  next check.
- Memory hygiene records a `hygiene` run and fires `on_digest_ready`.

## Deployment

- Linux: [deploy/kairo.service](deploy/kairo.service) is a hardened systemd unit
  with `User=kairo`, `StateDirectory=kairo`, `NoNewPrivileges`, `PrivateTmp`,
  `ProtectSystem=strict`, and `EnvironmentFile=-/etc/kairo/kairo.env`.
- macOS: [deploy/com.kairo.daemon.plist](deploy/com.kairo.daemon.plist) is a
  launchd template using `~/Library/Application Support/kairo` and
  `~/Library/Logs/kairo.log`, with a `PATH` that includes Homebrew.
- Sessions need no extra service: the daemon serves `kairo next`,
  `kairo wait`, watchers, threads, and memory/schedule calls over the same Unix
  socket. Session tokens live in `<home>/sessions/` (mode `0700`, files `0600`).
- For a workstation, `kairo install` followed by
  `kairo daemon start --background` gives a local daemon; `kairo daemon status`
  and `kairo daemon stop` manage it. Use systemd or launchd for production.

See [docs/deployment.md](docs/deployment.md) for production setup, backups, and
log collection.

## Documentation

- [Architecture](docs/architecture.md)
- [Configuration reference](docs/configuration.md)
- [Security model](docs/security.md)
- [CLI reference](docs/cli-reference.md)
- [Deployment guide](docs/deployment.md)
- [Contributing](CONTRIBUTING.md)
- [Security](SECURITY.md)
- [Changelog](CHANGELOG.md)

## Development

```bash
cargo fmt --all -- --check
cargo clippy -j 1 --workspace --all-targets -- -D warnings
cargo test -j 1 --workspace -- --test-threads=1
```

The integration suites under `crates/kairo-cli/tests/` cover the queue and
daemon, session and wake delivery, onboarding and attachment, and triage and
memory hygiene.

## License

MIT. See [LICENSE](LICENSE).
