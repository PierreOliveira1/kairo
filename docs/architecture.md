# Architecture

Kairo is a single Rust workspace with one operator-facing binary (`kairo`) and
seven crates in total (six libraries plus the CLI crate). The binary is
multi-call: its behavior depends on the first argument or on `argv[0]`.

## Multi-call binary

`crates/kairo-cli/src/main.rs` decides the mode before invoking `clap`:

1. It inspects `argv[0]`.
2. If the basename is not `kairo` (case-insensitive, with an optional `.exe`
   suffix stripped), it is a **tool shim**. The shim sends an `ExecTool` IPC
   request and exits with the tool result.
3. Otherwise it parses the normal CLI with `clap`. `kairo daemon start` runs the
   **daemon**; every other subcommand is the operator/agent **CLI**.

Shims are symlinks to the `kairo` executable placed in a private run directory
(`<home>/tmp/runs/<run_id>/bin`). The sandbox `PATH` points to that directory
first, followed by `/usr/bin:/bin`.

## Workspace map

| Crate | Responsibility |
| --- | --- |
| `kairo-core` | Domain enums and records, TOML configuration and validation, policy engine, cron/time helpers, approval hashing |
| `kairo-db` | SQLite migrations, single-writer actor, event queue, entity locks and leases, memories/FTS5, schedules, approvals, audits, cost report |
| `kairo-ipc` | NDJSON protocol types, Unix domain socket client/server, token-authenticated requests |
| `kairo-runners` | CLI runner execution with template rendering, usage parsers, OpenAI-compatible HTTP runner, triage response parsing |
| `kairo-sandbox` | Run sandbox layout, restricted environment, process groups, child wait/kill, Landlock policy |
| `kairo-vault` | Encrypted secret vault and passphrase resolution |
| `kairo-cli` | `kairo` binary, daemon loop, shim routing, tools, hooks, triage, hygiene, approvals, CLI output |

## Session-First runtime

An agent's `[session].delivery` selects how a ready event reaches a worker:

| Mode | Worker | Daemon role |
| --- | --- | --- |
| `pull` (default) | A live session calls `kairo next` or `kairo wait` | Triage, queue, leases, budgets |
| `wake` | The same live session, woken by `wake_cmd` | Triage plus a safe push notification |
| `cli` | A CLI runner spawned by the daemon | Triage plus runner execution |

In `pull` and `wake` the session is the worker. It may be Claude Code, OpenCode,
Codex, Antigravity, or a plain terminal (including Maestri-managed terminals).
Kairo does not boot a model process and does not depend on `claude -p`; it gives
the session a durable queue, leases, tools, memory, and budgets over the IPC
socket.

### Session lifecycle

1. `kairo next --agent <id>` sends a non-blocking claim to the daemon.
   `kairo wait` is the blocking variant: it returns as soon as an event or timer
   is ready, and claims it exactly like `next`.
2. Inside `BEGIN IMMEDIATE`, the daemon claims one ready event, creates the
   entity lock with `session.lease_secs`, opens an `execute` run, and returns the
   run id, agent, lease, and prompt.
3. The CLI writes `<home>/sessions/<agent_id>.token` atomically with mode `0600`
   in a `0700` directory. Later `kairo exec`, `kairo mem`, `kairo schedule`, and
   `kairo run finish` calls resolve that token through `--agent`.
4. Every session IPC renews the lease. `kairo run heartbeat` renews it
   explicitly. If renewal fails, the daemon revokes the token and rejects
   further calls with `lease_expired`.
5. `kairo run finish` completes the run in SQLite immediately, releases the
   entity lock, removes the token file, fires the usual completion hooks, and
   reports `more_events`. A positive count means another event is ready, so the
   session can loop back to `kairo next`.
6. If the session dies without finishing, the lease expires and the next claim
   recovers it like any other crashed run.

`kairo exec` does not use the shim `PATH` or a runner process. It sends
`ExecTool` to the daemon with the session token, so the Policy Engine, Vault,
rate limits, and SHA-256 approvals apply exactly as they do for shims. Exit
codes are the tool's real exit code, `75` for a pending approval, `126` for a
policy denial, and `124` when the outcome is unknown after a timeout.

### Push wake

With `delivery = "wake"`, the daemon notifies the session instead of waiting to
be polled. It runs `session.wake_cmd` only when all of these hold:

- an event is ready (`triaged = 1`) and not locked;
- the agent is not paused;
- no session run is active for the agent;
- `wake_cooldown_secs` has elapsed since the previous wake.

The wake command does not claim the event; the woken session claims it with
`kairo next`. The daemon dispatches the command asynchronously: a slow command
never blocks the daemon loop or other agents, and each agent has at most one
wake in flight. The command must return quickly and is killed after 15 seconds;
a command that waits for the agent's turn or stays attached to the session is
not suitable.

The command is executed with `/bin/sh -c` because it is operator configuration,
but with these constraints:

- only `{{agent_id}}` is substituted, and the value must match
  `^[A-Za-z0-9_-]{1,64}$`;
- event metadata is passed through `KAIRO_AGENT_ID`, `KAIRO_EVENT_ID`,
  `KAIRO_EVENT_TYPE`, `KAIRO_ENTITY_ID`, `KAIRO_PENDING_COUNT`, `KAIRO_HOME`,
  and `KAIRO_SOCKET`, plus the event JSON on stdin;
- `event_type`, `entity_id`, and `payload_json` are never interpolated into the
  shell command;
- the child runs with a cleared environment, its own process group, and a
  15-second cap; the group is killed when the command finishes or times out.

A `wake_cmd` is mandatory when `delivery = "wake"`.

### Triage gating

Migration v3 adds `events.triaged` (`0` or `1`, default `0`) and
`idx_events_ready (agent_id, status, triaged, available_at, priority DESC)`.
The daemon runs the triage pass for pending untriaged events of every agent:
deterministic prefilter, cheap model, circuit breakers, and the two-layer
decision.

For `pull` and `wake`, an escalated event is released back to the queue with
`status = pending`, `triaged = 1`; the triage lock is released and its run is
closed with `stage = triage, status = done`. Ignore and defer keep their usual
outcomes. A claim only takes ready events: `triaged = 1`, or `triaged = 0` when
the agent has no `[triage]` section, in which case the circuit breakers are
applied directly at claim time.

## Event flow

```
kairo emit / due schedules
   |
   v
events(status=pending, triaged=0)
   |
   | daemon loop: triage pass per agent
   v
prefilter_cmd + cheap openai_compat runner + circuit breakers
   |- ignore       -> ignored
   |- defer        -> pending, available_at delayed
   |- execute_fast -> done with the cheap model response
   `- escalate     -> triaged=1, ready
   |
   |- delivery = "cli"  -> daemon claim -> CLI runner -> complete_run
   |- delivery = "pull" -> kairo next/wait -> live session -> run finish
   `- delivery = "wake" -> wake_cmd -> live session -> kairo next -> run finish
   |
   v
lifecycle hooks (HTTP POST or operator shell)
```

### Headless path

The headless path (`delivery = "cli"`) is unchanged apart from the triage gate.
Each worker owns one claimed event, and the pool is bounded by
`daemon.max_concurrent_runs`. A session owns the run it claimed until
`kairo run finish` or lease expiry. `run_once` drains all currently eligible
events; `run_forever` repeats on `daemon.poll_interval_ms` and backs off up to
10 s after a transient database error.

## SQLite model

The database is opened with `journal_mode=WAL`, `synchronous=NORMAL`,
`busy_timeout=5000`, `foreign_keys=ON`, and `temp_store=MEMORY`. A single
dedicated thread owns the write connection and receives commands over a bounded
`mpsc` channel (capacity 256). Every mutation is serialized through that actor.

The schema has eight regular tables plus one FTS5 index:

| Table | Purpose |
| --- | --- |
| `events` | Durable queue: agent, type, entity, dedup key, payload, priority, status, wakeup depth, availability, triage flag |
| `entity_locks` | One lease per lock key: holder run and `leased_until` |
| `runs` | Executions for triage, execute, and hygiene: status, tokens, cost, summary, error, timestamps |
| `memories` | Durable memories: agent/entity scope, kind, confidence, TTL, archive flag |
| `schedules` | One-shot and cron schedules with payload, wakeup depth, enabled flag, and origin (`sch_*` or `cfg:*`) |
| `approvals` | Pending/decided tool approvals with immutable payload hash and result |
| `tool_audit` | Tool decisions (`allow`, `ask`, `deny`, `rate_limited`), exit code, duration, rule |
| `agent_overrides` | Persisted mode overrides per agent |
| `memories_fts` (virtual) | FTS5 index over memory content/entity/kind, kept in sync by triggers |

`memories_fts` is an external-content FTS5 table; insert, update, and delete
triggers keep it aligned with `memories`.

Migration v3 adds `events.triaged` (`INTEGER NOT NULL DEFAULT 0`) and
`idx_events_ready (agent_id, status, triaged, available_at, priority DESC)`, so
claims can select ready events without scanning the queue.

### Queue and leases

- Lock key: `agent_id` for global events and `agent_id:entity_id` for entity
  events.
- A claim runs in `BEGIN IMMEDIATE` and inserts the lock with `leased_until =
  now + lease * 1000`.
- Headless claims use `daemon.lease_secs`; session claims use
  `session.lease_secs` (default `300`, range `10..=86400`).
- A heartbeat task renews the lease every `daemon.heartbeat_secs`. Validation
  requires `heartbeat_secs * 2 <= lease_secs`.
- Session leases are renewed by any session IPC (`exec`, `mem`, `schedule`,
  `run heartbeat`, `run finish`). A failed renewal revokes the session token and
  the daemon returns `lease_expired`.
- `complete_run` and `defer_event` delete the lock only when
  `holder_run_id` matches. Otherwise they return `LeaseLost` and do not touch
  the run or event.
- If the lease is lost while triage or the runner is active, the worker cancels
  the future and exits without persisting a completion.
- On the next claim, expired locks are recovered: the old `running` run becomes
  `failed` with `lease expired (crash recovery)`, its event returns to
  `pending`, and the lock is deleted.
- Deferred runs are stored with `stage=triage` so they do not count toward the
  entity cooldown or the execute retry limit.

### Statuses

- Events: `pending`, `processing`, `done`, `ignored`, `failed`.
- Runs: `running`, `done`, `waiting`, `escalated`, `failed`, `timeout`.
- Run stages: `triage`, `execute`, `hygiene`.

## IPC protocol

- Transport: Unix domain socket at `<home>/daemon.sock` by default.
- Socket file permissions are `0600`; a missing parent directory is created
  with `0700`.
- Framing: one NDJSON request and one NDJSON response per connection.
- Maximum line size: 1 MiB (`MAX_IPC_LINE_BYTES`).
- Read/write timeout per connection: 30 s.
- Shim timeout: 90 s (`EXEC_TOOL_MAX_SECS 60 + HOOK_TIMEOUT_SECS 15 + 15`).
- Tool execution cap in the daemon: 60 s, also bounded by the agent budget.
- Hook timeout: 15 s.

Requests are tagged by `op`: `ping`, `mem_query`, `mem_put`, `schedule_add`,
`schedule_cancel`, `schedule_list`, `run_finish`, `exec_tool`. Responses are
tagged by `status` (`ok` or `err`).

Agent requests carry a run token: the ephemeral `KAIRO_RUN_TOKEN` for headless
runs, or a session token resolved from `<home>/sessions/<agent_id>.token`. The
daemon authorizes the token against the active run and revokes it when the run
ends; `kairo run finish` also removes the session file. Session commands use the
same request/response framing as the rest of the protocol.

The socket rejects a second live daemon on the same path; a stale socket is
removed only when connecting reports a refused connection or the file
disappeared. On drop, only the socket inode owned by that server is removed.

## Scheduler

`fire_due_schedules` runs in an immediate transaction. For each due schedule it
inserts an event with dedup key `sch:<schedule_id>:<next_run_at>`, then advances
the cron expression or disables a one-shot. Cron expressions are evaluated in
UTC and accept 5, 6, or 7 fields. For 5-field expressions, restricted day-of-month
and day-of-week fields use Unix OR semantics.

### Config schedules

At daemon startup, before `fire_due_schedules`, the daemon upserts every
`[[schedules]]` entry declared in `agent.toml`. Rows use the deterministic ID
`cfg:<agent_id>:<schedule_id>`, `wakeup_depth = 0` (so they do not consume the
agent's wakeup chain), and `created_by_run = NULL`.

- An enabled row with the same `cron_expr` keeps its `next_run_at`.
- New rows and rows whose cron changed or were re-enabled receive a new
  `next_run_at`.
- A `cfg:<agent_id>:*` row that no longer has a matching entry is set to
  `enabled = 0`. Rows with `sch_*` IDs are never touched.

`ScheduleCancel` rejects IDs starting with `cfg:` with `forbidden`; an agent
cannot silence the operator's proactive pulse through IPC.

## Hygiene

The daemon can run the memory hygiene routine on `daemon.hygiene_cron`
(equivalent to `kairo hygiene run` for an operator). A cycle is skipped if the
previous one is still running. Hygiene expires TTLs, consolidates recent
memories with a cheap `openai_compat` runner, records a `hygiene` run, and fires
`on_digest_ready`. See [configuration.md](configuration.md) and
[security.md](security.md) for limits.
