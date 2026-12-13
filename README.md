# Kairo

Kairo is an always-on autonomy runtime kernel for AI agents, written in Rust on
top of SQLite (WAL/FTS5). It owns the event queue, entity leases, budgets,
durable memory, tool policies, approvals, and crash recovery, and it exposes
that runtime to any live agent session.

Kairo is **Session-First**: it is a power CLI for a session that is already
running — Claude Code, OpenCode, Codex, Antigravity, or a plain terminal
(including Maestri-managed terminals). The session claims one event with
`kairo next`, works it with `kairo exec`, `kairo mem`, and `kairo schedule`, and
reports back with `kairo run finish`. There is no dependency on `claude -p` and
no per-event model process to boot.

The original headless model — one CLI runner per event — is still supported as
an optional mode (`delivery = "cli"`).

## Features

- **Session-First:** any live agent session pulls work with `kairo next` or
  blocks with `kairo wait`; the daemon hands out leases instead of spawning a
  subprocess.
- **Zero idle cost:** a `pull` or `wake` session consumes no tokens while no
  event is ready. `delivery = "wake"` pushes a wake command when work appears.
- **Always on:** a single daemon owns the event queue, entity leases, schedules,
  and the triage pipeline; it survives crashes and recovers expired leases.
- **Safe concurrency:** events for different entities run in parallel, while the
  same entity is never processed twice at the same time.
- **Isolated headless runs:** each `cli` run gets a restricted `PATH` with tool
  shims, a minimal environment, its own process group (`setsid` + `killpg`), and
  Linux Landlock filesystem rules.
- **Explicit tools:** `kairo exec` and tool shims go through the same policy
  engine, vault, rate limits, and SHA-256 approvals.
- **Cost control:** per-run and daily budgets, cooldowns, retry limits, cheap
  triage, and a `kairo cost report` aggregate.
- **Fail-closed tools:** no implicit shell, `env_clear`, vault-backed secrets,
  token-aware policy rules, atomic rate limits, and immutable approvals.
- **Durable memory:** FTS5 search, TTLs, per-entity scope, and a hygiene routine
  that consolidates duplicates without leaking entity data into global memory.

## Session-First

Each agent chooses how it receives work in `agent.toml`:

| `session.delivery` | Behavior |
| --- | --- |
| `pull` (default) | The live session asks for work with `kairo next` or `kairo wait`; the daemon never spawns a runner. A legacy `[runner]` without `[session]` keeps `cli` behavior. |
| `wake` | Same as `pull`, but the daemon runs the operator's `wake_cmd` when a triaged event is ready for an idle session, so a cold session wakes up and pulls. |
| `cli` | Headless mode: the daemon runs the configured CLI runner once per event. |

The queue, triage, budgets, entity locks, and the vault stay in the daemon in
all three modes. Session leases accept `10` to `86400` seconds (24 hours) and
default to `300`. See [Architecture](docs/architecture.md#session-first-runtime)
and [Configuration](docs/configuration.md#session-delivery).

## Architecture

| Crate | Responsibility |
| --- | --- |
| `kairo-core` | Domain types, TOML configuration, policy engine, time/cron |
| `kairo-db` | Single-writer SQLite actor, migrations, queue, leases, costs |
| `kairo-ipc` | NDJSON protocol over a Unix domain socket |
| `kairo-runners` | CLI and OpenAI-compatible runners, usage parsing |
| `kairo-sandbox` | Restricted environment, process groups, Landlock |
| `kairo-vault` | Encrypted secret vault (Argon2id + ChaCha20-Poly1305) |
| `kairo-cli` | `kairo` binary: CLI, daemon, session claims, shims, hooks, hygiene, triage |

The `kairo` binary is multi-call: it runs the daemon when invoked as
`kairo daemon start`, the operator/agent CLI for any other subcommand, and a tool
shim when invoked through a symlink whose `argv[0]` basename is not `kairo`.

See [docs/architecture.md](docs/architecture.md) for the event flow, SQLite
schema, IPC protocol, and lease semantics.

## Requirements

- Rust stable (edition 2021).
- A Unix-like operating system (Linux or macOS). The IPC transport is a Unix
  domain socket.
- Optional: Linux 5.13+ with Landlock enabled for filesystem confinement. Kairo
  degrades gracefully on kernels without Landlock.

SQLite is compiled in through the bundled `rusqlite` feature; no system SQLite
is required.

## Quickstart

```bash
cargo install --path crates/kairo-cli   # installs `kairo` into ~/.cargo/bin
# Alternative without installing: ./target/debug/kairo

export KAIRO_HOME="$HOME/.kairo"
```

### Session-First in five steps

1. Initialize the home. `kairo init` creates the layout, the SQLite database,
   and `agents/example/agent.toml` with `[session] delivery = "pull"`:

   ```bash
   kairo init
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

4. In a live session (Claude Code, OpenCode, Codex, Antigravity, or a terminal),
   claim the next ready event and work it. Every call renews the session lease
   automatically:

   ```bash
   kairo next --agent example

   # With the claimed prompt in hand:
   # (for an agent that declares a tool in [tools.<name>])
   kairo exec --agent example -- <declared-tool> <args...>
   kairo mem put --agent example --kind fact "Lead 42 asked for a proposal"
   kairo schedule add --agent example --in 1h --type followup \
     --reason "check in with lead 42"
   ```

   `next` claims without blocking and prints the run id, agent, lease, and the
   full prompt. When nothing is ready it prints `NO_EVENTS` and exits 0; use
   `kairo wait --agent example --timeout 5m` to block instead. `kairo exec` runs
   a tool declared in `[tools.<name>]` through the daemon policy engine, vault,
   rate limits, and approvals; it does not need PATH shims.

5. Finish the run:

   ```bash
   kairo run finish --agent example --status done --summary "Proposal sent"
   ```

   `run finish` completes the run in SQLite immediately, releases the entity
   lock, removes the session token, and prints
   `run_id=<id> status=done more_events=<n>`. If `more_events` is greater than
   zero, call `kairo next` again.

### Push wake: zero tokens while idle

Polling is not required. Set the agent to `wake` and give the daemon a command
that reaches the live session:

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
paused, no session run is active, and the cooldown has elapsed. The command gets
only `{{agent_id}}` substituted; event metadata arrives through environment
variables and stdin JSON, never through shell interpolation, with a cleared
environment and process-group cleanup. See
[security](docs/security.md#session-first-security).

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

At startup the daemon syncs each entry into SQLite in every delivery mode, with
the deterministic ID `cfg:<agent_id>:<schedule_id>` and `wakeup_depth = 0`, so
the pulse does not consume the agent's wakeup chain. Sync is idempotent:
unchanged entries keep their next run, and removing an entry then restarting
disables only that `cfg:*` schedule; `sch_*` schedules created with
`kairo schedule add` are preserved. `kairo schedule cancel` refuses `cfg:*` IDs
with `forbidden`. See
[Configuration](docs/configuration.md#proactive-schedules).

### Optional: headless runner (`delivery = "cli"`)

The pre-F6 per-event model remains available. It requires `[runner]`:

```toml
[session]
delivery = "cli"

[runner]
default = "claude"
max_turns = 20
```

The daemon then spawns the configured CLI runner for every claimed event, as
described in [architecture](docs/architecture.md#headless-path).

### Credentials

`kairo exec` and other tool calls inject vault secrets only when a tool declares
`env_from_vault`. Initialize the vault once:

```bash
export KAIRO_VAULT_PASSPHRASE='a-strong-passphrase'
kairo vault init
printf '%s' "$CRM_API_TOKEN" | kairo vault set CRM_API_TOKEN
```

Credential channels are covered in more detail below.

### Operations

```bash
kairo runs tail --limit 10
kairo approvals list --status pending
kairo approvals approve apr_...
kairo approvals reject apr_... --reason "out of scope"
kairo cost report --days 7
kairo cost report --days 30 --agent example
```

`kairo approvals approve` executes the tool with the `argv` frozen into the
approval hash; changing `argv_json` after the approval was created invalidates
it.

### Credential channels

The three channels are independent and do not substitute for one another:

| Channel | Configuration | Source |
| --- | --- | --- |
| CLI runner environment | `env_passthrough = ["ANTHROPIC_API_KEY"]` | daemon environment (`export`, systemd `EnvironmentFile`) |
| OpenAI-compatible runner | `api_key_secret = "LLM_FAST_KEY"` | Kairo vault |
| Tool secrets | `env_from_vault = ["CRM_API_TOKEN"]` | Kairo vault |

`kairo vault set` only feeds vault-backed consumers. It does not populate
`env_passthrough` variables for CLI runners.

A `pull` or `wake` session never needs runner credentials. It calls `kairo exec`
for tools and lets the daemon read the vault at execution time.

## Permission modes

| Mode | Effect |
| --- | --- |
| `paused` | Nothing runs; events stay queued |
| `observe` | Only `read_only` rules with `allow` execute |
| `draft` | Reads allowed; writes require approval |
| `supervised` | `allow` executes; `ask` and writes require approval |
| `autonomous` | `allow` and `ask` execute, except `always_ask` rules |

The effective mode is the `agent.toml` value or an override persisted by
`kairo agent pause|mode`. Decisions are fail-closed: undeclared tools, missing
rules, vault secrets in generic interpreters, or invalid policies result in
denial.

## Security model

- **No shell for tools.** External tools run through
  `Command::new(bin).args(argv)` with `env_clear()` and a restricted `PATH` made
  of shims. `kairo exec` uses the same daemon path. Hooks, the triage prefilter,
  and `session.wake_cmd` are the only operator-configured `/bin/sh -c`
  exceptions in `agent.toml`.
- **Session tokens.** `kairo next` writes the active run token to
  `<home>/sessions/<agent>.token` (`0600`, directory `0700`). Session commands
  resolve it with `--agent`; an explicit `KAIRO_RUN_TOKEN` always wins and
  blocks `next`, `wait`, and admin commands. The sessions directory is outside
  the Landlock policy of sandboxed `cli` runs.
- **Landlock on Linux for `cli` runs.** The ruleset is prepared in the parent
  before `fork` and applied in `pre_exec` (`setsid` + `prctl` +
  `landlock_restrict_self`). Reads
  cover `/usr`, `/bin`, `/lib`, `/lib64`, `/etc`, `/dev/zero`, `/dev/urandom`,
  `/dev/random`, the home skills directory, each agent skill, and the
  runner/Kairo binary directories. Writes cover the workspace, the run temp
  directory, and `/dev/null`. The home directory is never opened wholesale. A
  workspace equal to or above the home is rejected, and so is a workspace that
  is `<home>/sessions`, `<home>/agents`, or a path inside either.
- **macOS has no Landlock.** A `cli` run uses the same UID as the daemon. In
  `pull` and `wake`, filesystem isolation depends on the environment where the
  live session runs. Use a dedicated user and keep `KAIRO_HOME` outside the
  session's reach.
- **`KAIRO_RUN_TOKEN` is defense in depth.** Admin commands, `kairo next`, and
  `kairo wait` are blocked when the variable is present, including empty, but a
  same-UID agent can clear the variable or read files directly. It is not an
  absolute boundary.
- **Vault isolation in sessions.** A session never needs the vault passphrase:
  the daemon injects secrets only when it executes a permitted tool through
  `kairo exec` or an approval. Keep `KAIRO_VAULT_PASSPHRASE` and the key file out
  of the session environment; for a hard boundary, run the daemon as a dedicated
  user or on an isolated host.
- **Encrypted vault.** Argon2id + ChaCha20-Poly1305 envelope v2 with AAD,
  random salt/nonce per write, atomic `0600` writes, `flock`, permission and
  ownership checks, and zeroization on drop.
- **Immutable approvals.** SHA-256 over `agent_id`, tool name, and `argv_json`;
  the hash is validated before and after the claim, and `argv` is re-parsed from
  the claimed row.
- **Process tree cleanup.** Every child — runner, tool, hook, prefilter, or wake
  command — gets its own process group; the group is killed on timeout,
  cancellation, panic, and after normal leader exit, so background grandchildren
  do not outlive the run.

Read the full threat model and limits in [docs/security.md](docs/security.md).

## Observability

- `log_format = "json"` in `config.toml` emits structured logs to **stderr**;
  any other value selects the compact human format. Each run is inside a
  `kairo_run` span with `run_id` and `agent_id`.
- `kairo runs tail` lists recent executions with tokens and cost. Session
  claims appear as `execute` runs and reach their final status when
  `kairo run finish` succeeds.
- `kairo cost report [--days N] [--agent ID]` aggregates runs by agent and stage
  (`triage`, `execute`, `hygiene`) and prints a `TOTAL` row.
- Long tool output is truncated with a spillover file under
  `<workspace>/.kairo-output/` (`0600`, directory `0700`).

## Deployment

- Linux: [deploy/kairo.service](deploy/kairo.service) is a hardened systemd unit
  with `User=kairo`, `StateDirectory=kairo`, `NoNewPrivileges`, `PrivateTmp`,
  `ProtectSystem=strict`, and `EnvironmentFile=-/etc/kairo/kairo.env`.
- macOS: [deploy/com.kairo.daemon.plist](deploy/com.kairo.daemon.plist) is a
  launchd template using `~/Library/Application Support/kairo` and
  `~/Library/Logs/kairo.log`, with a `PATH` that includes Homebrew.
- Session-First needs no extra service: the daemon serves `kairo next`,
  `kairo wait`, and `kairo exec` over the same Unix socket. Session tokens live
  in `<home>/sessions/` (mode `0700`, files `0600`).

See [docs/deployment.md](docs/deployment.md) for production setup, backups, and
log collection.

## Documentation

- [Architecture](docs/architecture.md)
- [Configuration reference](docs/configuration.md)
- [Security model](docs/security.md)
- [CLI reference](docs/cli-reference.md)
- [Deployment guide](docs/deployment.md)
- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)
- [Changelog](CHANGELOG.md)

## Development

```bash
cargo fmt --all -- --check
cargo clippy -j 1 --workspace --all-targets -- -D warnings
cargo test -j 1 --workspace -- --test-threads=1
```

The integration suites under `crates/kairo-cli/tests/` cover the durable core,
IPC/memory/schedules, shim/policy/vault/approvals, triage/hygiene, and the final
stress and security suite (`slice5_stress.rs`).

## License

MIT. See [LICENSE](LICENSE).
