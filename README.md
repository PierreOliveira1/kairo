# Kairo

Kairo is a lean, always-on autonomy kernel for AI agents, written in Rust on top
of SQLite (WAL/FTS5). It gives any live harness a durable event queue, session
leases, proactive schedules, budgets, and durable memory, while the harness
keeps doing what it does best: calling its own models, tools, and CLIs.

Kairo is **not a harness and not a tool proxy**. It does not run the agent's
coding session or wrap its tools. The agent runs in Claude Code, OpenCode,
Codex, Antigravity, Maestri, tmux, or any other live terminal, and calls
`pandora`, `gh`, `git`, or any CLI/MCP directly in that harness. Kairo only
calls an optional model for cheap triage and memory hygiene. Everything else is
queue, lease, schedule, budget, and memory correctness.

## Install

### Prebuilt binary (recommended)

```bash
curl -fsSL https://raw.githubusercontent.com/PierreOliveira1/kairo/main/install.sh | sh
```

The installer detects macOS or Linux and arm64 or x86_64, downloads the matching
release asset, verifies its SHA-256 checksum from `checksums.txt`, and installs
`kairo` to `~/.local/bin`. Override the destination with `KAIRO_INSTALL_DIR` and
pin a release with `KAIRO_VERSION=v0.1.0`.

### Cargo from git

```bash
cargo install --git https://github.com/PierreOliveira1/kairo.git kairo-cli
```

### From source

```bash
git clone https://github.com/PierreOliveira1/kairo.git
cd kairo
cargo install --path crates/kairo-cli
```

Then install the conversational skill:

```bash
kairo install
```

Keep the binary current with:

```bash
kairo upgrade --check                 # report whether a newer release exists
kairo upgrade                         # install the latest release
kairo upgrade --version v0.1.0        # install a specific release
```

`kairo upgrade` downloads the matching release asset and verifies its SHA-256
checksum before replacing the binary.

## Quickstart

1. Install the binary (see [Install](#install)) and the conversational skill:

   ```bash
   kairo install
   ```

   `kairo install` initializes `~/.kairo` idempotently and writes the `kairo`
   skill to `~/.claude/skills/kairo/SKILL.md` and
   `~/.agents/skills/kairo/SKILL.md`. Use `--client claude` or
   `--client agents` for one harness, and `--dir` to change the target root.

2. Open Claude Code, OpenCode, Codex, or another harness and say:

   > Create a Kairo agent and attach it to you.

   The skill drives `kairo agent create`, writes a `ROLE.md`, and runs
   `kairo attach`. The agent starts with its role, recent runs, memories,
   schedules, and pending events already loaded.

3. Close the session. The agent goes `offline`: the daemon stops waking it,
   skips its cron pulses without accumulating stale events, and keeps external
   events queued.

4. Come back later, list the agents, and attach again:

   ```bash
   kairo agent list
   kairo attach <id>
   ```

   `kairo attach` returns the role and the full resume package, so the agent
   continues exactly where it stopped. No TOML editing and no daemon restart.

## How it works

1. `kairo attach <id>` registers a live session and returns the role plus the
   resume package.
2. `kairo emit` or a declarative schedule enqueues an event.
3. The daemon triages the event and marks it ready for the agent.
4. The live session claims it with `kairo next` or `kairo wait`.
5. The session does the work with its own tools and reports back with
   `kairo run finish`.
6. The daemon keeps the queue, lease, budget, and memory state durable.

The queue, leases, schedules, and memories live in one SQLite database owned by
a single daemon. Sessions never write SQLite directly.

## Features

- **Conversational onboarding:** `kairo install` writes the skill, then
  `kairo agent create`, `kairo agent role`, and `kairo attach` build and resume
  an agent from inside the harness.
- **Live presence:** an attachment is tied to the host session PID. Closing the
  session puts the agent `offline`; `kairo attach` restores its role, recent
  runs, memories, schedules, and pending events.
- **Hot reload:** `kairo agent create` and `kairo agent delete` send
  `ReloadAgents`, so the daemon picks up new agents and schedules without a
  restart.
- **Session-First:** any live session pulls work with `kairo next` or blocks
  with `kairo wait`. Idle sessions cost zero tokens.
- **Push wake:** `delivery = "wake"` lets the daemon nudge a cold session with a
  fast, asynchronous command when work is ready.
- **Proactive schedules:** declare cron pulses in `agent.toml`; the daemon
  keeps them in sync and protects them from agent cancellation.
- **Always on:** the daemon owns the event queue, entity leases, retries, and
  crash recovery. Expired leases are reclaimed.
- **Durable memory:** FTS5 search, TTLs, per-entity scope, and a hygiene routine
  that consolidates duplicates without leaking entity data into global memory.
- **Cost control:** a daily budget, wakeup-chain limits, entity cooldowns, and a
  `kairo cost report` aggregate.
- **Optional cheap triage:** a deterministic prefilter plus an optional
  OpenAI-compatible model decide whether an event is worth a full session turn.
- **Harness-neutral:** Claude Code, OpenCode, Codex, Antigravity, Maestri, tmux,
  or a plain shell. Kairo only needs a process that can call the `kairo` CLI.
- **Self-upgrade:** `kairo upgrade` checks GitHub Releases and verifies the
  SHA-256 checksum before replacing the binary.

## Architecture

Kairo is four crates:

| Crate | Responsibility |
| --- | --- |
| `kairo-core` | Domain types, TOML configuration, cron/time, IDs, errors |
| `kairo-db` | Single-writer SQLite actor, migrations, queue, leases, memories, schedules, costs |
| `kairo-ipc` | NDJSON protocol over a Unix domain socket |
| `kairo-cli` | `kairo` binary: CLI, daemon, session handling, triage, hygiene, hooks |

The `kairo` binary is the operator and agent CLI. `kairo daemon start` runs the
long-lived daemon; every other subcommand talks to it over the Unix socket.

See [docs/architecture.md](docs/architecture.md) for the event flow, SQLite
schema, IPC protocol, and lease semantics.

## Requirements

- Rust stable (edition 2021).
- A Unix-like operating system (Linux or macOS). The IPC transport is a Unix
  domain socket.
- No system SQLite is required: SQLite is compiled in through the bundled
  `rusqlite` feature.

## Manual walkthrough

```bash
# Assumes kairo is installed; see Install above.
export KAIRO_HOME="$HOME/.kairo"
kairo init
```

`kairo init` creates the home layout, the SQLite database, a working
`config.toml`, and `agents/example/agent.toml`.

### Session-First in five steps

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

2. Start the daemon (in production this is a supervised service; see
   [deployment](docs/deployment.md)):

   ```bash
   kairo daemon start
   ```

3. Enqueue work from another terminal:

   ```bash
   kairo emit --agent example --type message --entity lead:42 \
     --json '{"text":"I would like a proposal"}'
   ```

4. In a live session (Claude Code, OpenCode, Codex, Antigravity, Maestri, or a
   terminal), claim the next ready event and work it:

   ```bash
   kairo next --agent example

   # With the claimed prompt in hand, use your normal tools directly:
   gh pr list
   git status

   kairo mem put --agent example --kind fact "Lead 42 asked for a proposal"
   kairo schedule add --agent example --in 1h --type followup \
     --reason "check in with lead 42"
   ```

   `next` claims without blocking and prints the run id, agent, lease, and the
   full prompt. When nothing is ready it prints `NO_EVENTS` and exits 0; use
   `kairo wait --agent example --timeout 5m` to block instead. Every session
   call renews the lease.

5. Finish the run:

   ```bash
   kairo run finish --agent example --status done --summary "Proposal sent"
   ```

   `run finish` completes the run in SQLite immediately, releases the entity
   lock, removes the session token, and prints
   `run_id=<id> status=done more_events=<n>`. If `more_events` is greater than
   zero, call `kairo next` again.

### Push wake: zero tokens while idle

Polling is not required. Set the agent to `wake` and give the daemon a fast
command that reaches the live session:

```toml
[session]
delivery = "wake"
wake_cmd = "tmux send-keys -t kairo 'kairo next --agent {{agent_id}}' Enter"
wake_cooldown_secs = 10
```

`wake_cmd` must return quickly. The daemon dispatches it asynchronously: a slow
command never blocks the daemon loop or other agents, and each agent has at most
one wake in flight. The process is killed after 15 seconds. Do not use a command
that waits for the agent's turn or stays attached to the session; use a
fire-and-forget trigger such as `tmux send-keys`, a fast webhook
(`curl -fsS -m 5 -X POST https://ops.example.com/kairo/wake`), or a small
dispatcher script.

The daemon runs `wake_cmd` only when a triaged event is ready, the agent is not
paused, no session run is active, and the cooldown has elapsed. Only
`{{agent_id}}` is substituted; event metadata arrives through `KAIRO_*`
environment variables and stdin JSON, never through shell interpolation, with a
cleared environment and process-group cleanup. See
[security](docs/security.md#operator-shell-commands).

### Proactive schedules

An agent can declare cron pulses directly in `agent.toml`, so it starts
proactive without an external `kairo emit`:

```toml
[[schedules]]
id = "daily-pipeline-check"
cron = "0 13 * * 1-5"
event_type = "proactive_check"
reason = "Review stalled leads and open campaigns"
```

At startup the daemon syncs each entry into SQLite with the deterministic ID
`cfg:<agent_id>:<schedule_id>` and `wakeup_depth = 0`, so the pulse does not
consume the agent's wakeup chain. Sync is idempotent: unchanged entries keep
their next run, and removing an entry then restarting disables only that
`cfg:*` schedule; `sch_*` schedules created with `kairo schedule add` are
preserved. The agent cannot cancel a `cfg:*` pulse with
`kairo schedule cancel`; the daemon returns `forbidden`. See
[Configuration](docs/configuration.md#proactive-schedules).

## Configuration

Configuration lives in the Kairo home:

- `config.toml` for daemon behavior and the optional model used by triage and
  memory hygiene.
- `agents/<id>/agent.toml` for identity, session delivery, budgets, triage,
  schedules, and hooks.
- `agents/<id>/ROLE.md` for the agent's role text, injected as `# Role` and
  returned by `kairo attach`.

`kairo agent create` writes all three pieces (agent, workspace, and optional
role). `kairo agent role` shows or updates the role. `session.require_attach`
decides whether the agent waits for a live attachment; `kairo agent create`
defaults it to `true` and `--always-on` sets it to `false`.

Kairo never stores model keys. `[llm].api_key_env` names an environment
variable that the daemon reads from its own environment; the name must not start
with `KAIRO_`.

See [docs/configuration.md](docs/configuration.md) for every key, default, and
validation rule.

## Agent status and modes

`kairo agent list` shows one status per agent: `online`, `offline`, `active`, or
`paused`.

| Status | Meaning |
| --- | --- |
| `online` | A live session is attached with `kairo attach`. |
| `offline` | `require_attach = true` and no live session is attached. Wakes are suppressed and cron pulses are skipped. |
| `active` | Always-on agent (`require_attach = false`) without a live attachment. |
| `paused` | Mode `paused`; no work is released. |

`kairo agent pause <id>` and `kairo agent resume <id>` persist the mode override
in SQLite.

### Presence and resume

`kairo attach <id>` binds the agent to the host session PID (detected
automatically, or passed with `--pid`). It returns a complete resume package:

- `ROLE.md`;
- the last 5 runs;
- the 10 most recent memories;
- active schedules;
- pending events.

`kairo detach <id>` removes the attachment explicitly. If the host process
exits, the daemon detects it with a liveness check and detaches automatically.
While the agent is offline, external `kairo emit` events stay queued and cron
pulses advance `next_run_at` without enqueueing stale events.

## Security model

Kairo is deliberately small. Its job is queue, lease, schedule, budget, and
memory correctness for a live session; it does not try to be the harness.

- **No harness sandbox.** Kairo does not confine the agent's filesystem,
  network, or tools. Tool permissions and credentials belong to the harness and
  to dedicated CLIs such as `pandora`. Run the daemon as a dedicated user when
  you need separation.
- **Untrusted event boundary.** Event payloads and model output are wrapped in
  an escaped `<untrusted_event_data>` block and treated as data, never
  instructions.
- **Session tokens.** `kairo next` writes the active run token to
  `<home>/sessions/<agent>.token` (`0600`, directory `0700`). Loose permissions
  and symlinks are rejected; the token is never printed by `next` or `wait`.
  An explicit `KAIRO_RUN_TOKEN` always wins and blocks admin commands.
- **Live presence.** `kairo attach` records the host PID; when the session dies,
  the daemon removes the attachment. Agents with `require_attach = true` then
  stop wakes and cron pulses.
- **Workspace containment.** A workspace cannot contain `..`, be the Kairo home
  or an ancestor of it, or overlap `<home>/sessions` or `<home>/agents`.
- **Operator shell commands.** `session.wake_cmd`, hook shell targets, and
  `triage.prefilter_cmd` are the only `/bin/sh -c` exceptions. They run with a
  cleared environment, their own process groups, and a 15-second cap; event data
  is never interpolated into the command.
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
- Memory hygiene records a `hygiene` run and fires `on_digest_ready`.

## Deployment

- Linux: [deploy/kairo.service](deploy/kairo.service) is a hardened systemd unit
  with `User=kairo`, `StateDirectory=kairo`, `NoNewPrivileges`, `PrivateTmp`,
  `ProtectSystem=strict`, and `EnvironmentFile=-/etc/kairo/kairo.env`.
- macOS: [deploy/com.kairo.daemon.plist](deploy/com.kairo.daemon.plist) is a
  launchd template using `~/Library/Application Support/kairo` and
  `~/Library/Logs/kairo.log`, with a `PATH` that includes Homebrew.
- Sessions need no extra service: the daemon serves `kairo next`,
  `kairo wait`, and memory/schedule calls over the same Unix socket. Session
  tokens live in `<home>/sessions/` (mode `0700`, files `0600`).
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
daemon, session and wake delivery, and triage and memory hygiene.

## License

MIT. See [LICENSE](LICENSE).
