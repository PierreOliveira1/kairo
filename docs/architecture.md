# Architecture

Kairo is a single Rust workspace with four crates and one operator/agent binary,
`kairo`. `kairo daemon start` runs the long-lived daemon; every other subcommand
talks to it over a Unix domain socket.

## Workspace map

| Crate | Responsibility |
| --- | --- |
| `kairo-core` | Domain types, TOML configuration and validation, time/rhythm, schedules, watchers, sources, threads, IDs, errors |
| `kairo-db` | SQLite schema and migrations, single-writer actor, event queue, entity locks, leases, memories/FTS5, schedules, watchers, sources, threads, cost report |
| `kairo-ipc` | NDJSON protocol types, Unix domain socket client/server, token-authenticated requests |
| `kairo-cli` | `kairo` binary, daemon loop, session handling, watcher loop, source loop, wake driver, triage, memory hygiene, hooks, CLI output |

Kairo is a kernel and partner runtime, not a harness. It does not run the agent's
coding session or proxy tool calls; it only calls an optional model for triage
and memory hygiene. The live harness owns its tools, credentials, and model
access; Kairo owns the durable queue, leases, rhythm, watchers, threads, budgets,
and memories.

## Runtime model

An agent is driven by a live session: Claude Code, OpenCode, Codex, Antigravity,
Maestri, tmux, or any other process that can call the `kairo` CLI. The daemon
never runs the agent's harness or starts a coding session. `ROLE.md` defines the
partner's mission and judgment, so the same runtime supports engineering,
operations, growth, research, support, or any other role.

`agent.toml` selects how a ready event reaches the session:

| `session.delivery` | Behavior |
| --- | --- |
| `pull` (default) | The session asks for work with `kairo next` or `kairo wait`. |
| `wake` | Same as `pull`, plus a wake channel when a triaged event is ready for an idle session. |

`kairo attach` detects OpenCode and tmux and configures push wake through the
built-in `kairo wake-driver`. If detection fails, the attachment reports
`wake=pull` and the session waits with `kairo wait`. A custom `--wake-cmd` always
wins for that attachment.

### Partner Context Brief

`kairo next`, `kairo wait`, and `kairo attach` return the Partner Context Brief:

- `# Now`: current local time with the agent timezone and offset;
- `# Role`: `ROLE.md` content, escaped and injected as context;
- `# Open Threads`: open, waiting, and blocked persistent threads;
- `# Recent Memories`: recent durable memories for the agent and entity;
- `# Active Watchers & Rhythm`: enabled watchers and upcoming rhythmic pulses;
- `# Skill Catalog`: configured skill files and descriptions;
- `# Event`: the primary claimed event, with payload inside the escaped untrusted
  block;
- `# Additional Queued Events (N)`: coalesced events from the same entity, each
  payload inside the escaped untrusted block.

The brief is assembled by the daemon, so every wake starts with the same working
state even if the harness session restarted.

### Session lifecycle

1. `kairo next --agent <id>` sends a non-blocking claim to the daemon.
   `kairo wait` is the blocking variant: it returns as soon as an event, timer, or
   watcher trigger is ready, and claims it exactly like `next`.
2. Inside `BEGIN IMMEDIATE`, the daemon claims one primary ready event plus up to
   `session.coalesce_max_events - 1` additional ready events for the same
   `(agent, entity)`, creates the entity lock with `session.lease_secs`, opens an
   `execute` run, and returns the Partner Context Brief.
3. The CLI writes `<home>/sessions/<agent_id>.token` atomically with mode
   `0600` in a `0700` directory. Later inbox, memory, schedule, thread, and
   finish calls resolve that token through `--agent`.
4. Every session IPC renews the lease. The daemon also keeps the lease alive
   automatically while the attached session PID is alive. `kairo run heartbeat`
   remains available for explicit renewal. If renewal fails, the daemon revokes
   the token and rejects further calls with `lease_expired`.
5. `kairo run finish` completes the run and every event claimed by it in SQLite
   immediately, releases the entity lock, removes the token file, fires the
   completion hooks, and reports `more_events`. A positive count means another
   event is ready, so the session can loop back to `kairo next`.
6. If the session dies without finishing, the lease expires and the next claim
   recovers it like any other crashed run; every event claimed by the run returns
   to `pending`.

A session can have only one active run. A second claim returns
`active_run_exists` and does not extend the previous lease; the session must
finish the previous run first.

### Burst coalescing

When several ready events share the same `(agent, entity)` before a claim, the
claim takes the primary event and up to `session.coalesce_max_events - 1`
companions. `coalesce_max_events` defaults to `10` and accepts `1..=50`; `1`
disables companion claims. Every member records `claimed_by_run`, appears under
`# Additional Queued Events (N)`, and is escaped like the primary event.
`kairo run finish` closes the whole group atomically. A crash or lease expiry
returns every event claimed by the run to `pending`.

Global events (no entity) are claimed one at a time and are not coalesced;
`kairo inbox` can still absorb them.

### Presence and resume

`kairo attach <id>` registers the agent in `session_attachments` with the host
session PID. The PID is detected by walking up from the CLI process past
`sh -c`/`bash -c` subshells, or supplied with `--pid`. `kairo detach` removes the
row.

The daemon probes the PID with a signal-0 liveness check. When it is gone
(`ESRCH`), the attachment is removed. An agent with `require_attach = true`
becomes `offline`: wakes are suppressed, and schedules and watchers advance
without enqueueing events. External `kairo emit` events stay queued until the
next attach. An always-on agent (`require_attach = false`) remains `active` and
is not gated on an attachment.

Attach returns the full resume package: `ROLE.md`, open threads, the last five
runs, the ten most recent memories, enabled watchers, active schedules, and
pending events.

`session.require_attach` controls the offline state. Hand-written agents default
to `false` (always-on). `kairo agent create` writes `true`; `--always-on`
writes `false`.

`kairo agent list` reports `online`, `offline`, `active`, or `paused`. `active`
is an always-on agent without a live attachment.

### Hot reload

`kairo agent create`, `kairo agent delete`, `kairo agent role`, `kairo watch add`,
`kairo watch remove`, `kairo source add`, and `kairo source remove` send
`ReloadAgents`. The daemon reloads `agents/*/agent.toml` and `config.toml` into
the shared configuration, then resyncs `[[schedules]]`, `[[watchers]]`, and
`[[sources]]` without restarting. Deleting an agent removes its attachment and
disables its orphan `cfg:*` schedules and config watchers; removed sources are
disabled by the same sync.

### Push wake and the wake driver

With `delivery = "wake"`, the daemon notifies the session instead of waiting to
be polled. It wakes only when all of these hold:

- an event is ready (`triaged = 1`) and not locked;
- the agent is not paused or offline;
- no session run is active for the agent, except for a steer wake;
- `wake_cooldown_secs` has elapsed since the previous wake.

The wake does not claim the event. A normal woken session claims it with
`kairo next`; a steer wake absorbs it with `kairo inbox`. The daemon dispatches
the wake asynchronously: a slow command never blocks the daemon loop or other
agents, and each agent has at most one wake in flight. The command is killed
after 15 seconds.

Wake commands receive `KAIRO_WAKE_MODE=wake` and `"mode":"wake"` on stdin for a
normal wake. A steer wake uses `steer` instead; see below.

`kairo wake-driver` is a built-in helper that delivers a direct argv wake to
OpenCode or tmux without a shell. A custom `session.wake_cmd` is operator
configuration and runs through `/bin/sh -c` with these constraints:

- only `{{agent_id}}` is substituted, and the value must match
  `^[A-Za-z0-9_-]{1,64}$`;
- event metadata is passed through `KAIRO_AGENT_ID`, `KAIRO_EVENT_ID`,
  `KAIRO_EVENT_TYPE`, `KAIRO_ENTITY_ID`, `KAIRO_PENDING_COUNT`,
  `KAIRO_WAKE_MODE`, `KAIRO_HOME`, and `KAIRO_SOCKET`, plus the event JSON on
  stdin;
- `event_type`, `entity_id`, and `payload_json` are never interpolated into the
  shell command;
- the child runs with a cleared environment, its own process group, and a
  15-second cap; the group is killed when the command finishes or times out.

### Mid-run live steering

With `session.steer_enabled = true` (the default), an event whose priority is at
least `session.steer_min_priority` (default `80`) and that arrives while the
agent has an active run is marked with `steered_at` and dispatches a steer wake
instead of waiting for the run to end. The wake does not claim the event.

The wake command receives `KAIRO_WAKE_MODE=steer` and `"mode":"steer"` on stdin.
`kairo wake-driver opencode` uses `"delivery":"steer"` in that mode, injecting
the notice before the next model call even in the middle of a task, and points
the session at `kairo inbox`.

`kairo inbox --agent <id>` uses the active run token and the `DrainInbox` IPC
request to absorb pending events for the same entity or for free entities into
the current run. It never takes a lock held by another run. Text output contains
escaped `<untrusted_event_data>` blocks or `NO_EVENTS`; every absorbed event
carries `claimed_by_run` and closes atomically with `kairo run finish`. With
`steer_enabled = false`, the event stays queued for the next claim.

### Watchers

Watchers are ambient operator commands stored in `watchers`. Each row has an
interval, a mode, an event type, optional entity, reason, active hours, and an
initial-emit flag. The daemon loop runs due watchers asynchronously, captures at
most 16 KiB of stdout, and compares the result:

- `on_change` emits only when the output hash differs from the last stored hash;
- `non_empty` emits only when the output contains non-whitespace.

Watcher output is never interpolated into a shell command. It becomes the event
payload, which is wrapped in the untrusted event boundary before reaching the
model. Watchers run through a controlled operator shell with `env_clear()`, a
15-second timeout, and their own process group. `watch add` and `watch remove`
are operator commands; `watch list` is read-only.

### Event sources (1-to-N)

Sources are global channels, declared in `config.toml` or added by the operator
at runtime, not under an agent. One source polls a shared inbox, bot, issue
tracker, or script and routes each event to a named agent. It is the 1-to-N
companion to a watcher: a watcher belongs to one agent and reports output
changes, while a source is shared and carries its own cursor.

Each source row stores `id`, `cmd`, `every`, `enabled`, the cursor, and the next
check. The daemon executes due sources asynchronously and reads NDJSON from
stdout:

```json
{"agent":"sre-partner","type":"message","entity":"incident:42","dedup":"inbox:42","priority":80,"payload":{"text":"Deploy failed"}}
{"cursor":"2026-12-14T10:00:00Z"}
```

- Up to 100 event lines are accepted per run; each payload is at most 16 KiB.
- A cursor directive after the 100th event is ignored so the cursor never skips
  discarded events; emit at most 100 events per run or a `{"cursor": ...}` line
  after each batch.
- The optional cursor directive is at most 4 KiB.
- Events and the cursor advance in the same SQLite transaction, so a crash never
  moves the cursor past events that were not enqueued.
- A non-zero exit discards events and leaves the cursor unchanged.
- If stdout exceeds 256 KiB, it is truncated and the whole run is discarded as a
  failure: zero events are emitted and the cursor is preserved.
- An event for an unknown agent is ignored with a warning.
- Execution has a 30-second timeout and its own process group.
- The command receives `PATH`, `HOME`, `LANG`, `KAIRO_HOME`, `KAIRO_SOURCE_ID`,
  and `KAIRO_SOURCE_CURSOR`, plus `{"source_id","cursor"}` on stdin.
- `kairo source list` reads source state over IPC inside a run. `source add` and
  `source remove` are operator commands.

`[[sources]]` entries are synced as `cfg:<id>` and removed sources are disabled
on hot reload. `kairo source remove` refuses `cfg:*` IDs; the operator edits
`config.toml` instead.

### Triage gating

The daemon triages pending events with `triaged = 0` before they become
claimable. Triage has two layers:

- `prefilter_cmd`, an optional operator command. Exit `10` means ignore, exit
  `0` continues, and any other result logs a warning and continues.
- An optional OpenAI-compatible model, configured by `[llm]` and enabled by
  `[triage]`. It answers with a decision: `ignore`, `defer`, `execute_fast`, or
  `escalate`.

`ignore` finishes the event as ignored. `defer` returns it to the queue with a
delayed `available_at`. `execute_fast` finishes it as done with the model's
short response. `escalate` marks the event ready (`triaged = 1`) and releases
the triage lock; the live session claims it with `kairo next`.

When model triage is not enabled, deterministic checks and circuit breakers run
when a session claims the event. Events for agents without a triage section can
be claimed without a model pass.

## Event flow

```
kairo emit / schedule due / watcher trigger / source NDJSON
   |
   v
events(status=pending, triaged=0)
   |
   | daemon triage pass
   v
prefilter_cmd + optional [llm] model + circuit breakers
   |- ignore       -> ignored
   |- defer        -> pending, available_at delayed
   |- execute_fast -> done with the model response
   `- escalate     -> triaged=1, ready
   |
   |- pull -> kairo next/wait -> live session -> run finish
   |- wake -> wake driver / wake_cmd -> live session -> kairo next -> run finish
   `- steer -> wake driver / wake_cmd -> kairo inbox -> run finish
   |
   v
completion hooks
```

The daemon polls on `daemon.poll_interval_ms` and bounds concurrent work with
`daemon.max_concurrent_runs`. A slow session only holds its own entity lock;
other entities continue.

## SQLite model

The database is opened with `journal_mode=WAL`, `synchronous=NORMAL`,
`busy_timeout=5000`, `foreign_keys=ON`, and `temp_store=MEMORY`. A single
dedicated thread owns the write connection and receives commands over a bounded
`mpsc` channel. Every mutation is serialized through that actor.

Schema v5 has ten regular tables plus one FTS5 index:

| Table | Purpose |
| --- | --- |
| `events` | Durable queue: agent, type, entity, dedup key, payload, priority, status, triage flag, wakeup depth, availability, claim owner, steer timestamp |
| `entity_locks` | One lease per lock key: holder run and `leased_until` |
| `runs` | Executions for triage, execute, and hygiene: status, stage, tokens, cost, summary, error, timestamps |
| `memories` | Durable memories: agent/entity scope, kind, confidence, TTL, archive flag |
| `schedules` | One-shot, cron, every, and window schedules: `sch_*` from the agent, `cfg:*` from `agent.toml`; stores `spec_json` and compatibility `cron_expr` |
| `agent_overrides` | Persisted mode overrides per agent |
| `session_attachments` | Live presence: agent id, host session PID, wake command, attach and last-seen timestamps |
| `threads` | Persistent working state: title, status, priority, entity, next step, notes |
| `watchers` | Ambient per-agent commands: interval, mode, event type, active hours, last hash/excerpt, next check |
| `sources` | Global multi-agent event sources: command, interval, enabled flag, cursor, next check |
| `memories_fts` (virtual) | FTS5 index over memory content/entity/kind, kept in sync by triggers |

`sources` has `idx_sources_due` for due checks. Sources are global rows keyed by
their own ID; `cfg:<id>` is used for declarative entries from `config.toml`.
`events` stores `claimed_by_run` for every event claimed by a run and
`steered_at` for mid-run steering; `idx_events_claimed_run` supports run-scoped
completion and recovery.

`memories_fts` is an external-content FTS5 table; insert, update, and delete
triggers keep it aligned with `memories`. The schema includes
`events.triaged` and `idx_events_ready (agent_id, status, triaged, available_at,
priority DESC)`, so claims select ready events without scanning the queue.

### Queue and leases

- Lock key: `agent_id` for global events and `agent_id:entity_id` for entity
  events.
- A claim runs in `BEGIN IMMEDIATE` and inserts the lock with `leased_until =
  now + lease`.
- Session claims use `session.lease_secs` (default `1800`, range
  `10..=86400`).
- A heartbeat task renews the daemon's leases every `daemon.heartbeat_secs`.
  Validation requires `heartbeat_secs * 2 <= daemon.lease_secs`.
- Session leases are renewed by any session IPC (`inbox`, `mem`, `schedule`,
  `thread`, `run heartbeat`, `run finish`) and automatically while the attached
  PID lives. A failed renewal revokes the token and the daemon returns
  `lease_expired`.
- `complete_run` and `defer_event` delete the lock only when `holder_run_id`
  matches. Otherwise they return `LeaseLost` and do not touch the run or event.
- `claimed_by_run` ties every event in a coalesced or inbox group to its run.
  `complete_run` closes all of them atomically; crash recovery returns all of
  them to `pending`.
- On the next claim, expired locks are recovered: the old `running` run becomes
  `failed` with `lease expired (crash recovery)`, every event claimed by the run
  returns to `pending`, and the lock is deleted.
- Deferred runs are stored with `stage=triage` so they do not count toward the
  entity cooldown or the execute retry limit.

### Statuses

- Events: `pending`, `processing`, `done`, `ignored`, `failed`.
- Runs: `running`, `done`, `waiting`, `escalated`, `failed`.
- Run stages: `triage`, `execute`, `hygiene`.
- Agent status: `online`, `offline`, `active`, `paused`.
- Threads: `open`, `waiting`, `blocked`, `done`.
- Watchers: `on_change`, `non_empty`.

## IPC protocol

- Transport: Unix domain socket at `<home>/daemon.sock` by default.
- Socket file permissions are `0600`; a missing parent directory is created
  with `0700`.
- Framing: one NDJSON request and one NDJSON response per connection.
- Maximum line size: 1 MiB.
- Read/write timeout per connection: 30 s.
- Hook timeout: 15 s.

Requests: `Ping`, `ClaimWork`, `RunHeartbeat`, `RunFinish`, `DrainInbox`,
`MemQuery`, `MemPut`, `ScheduleAdd`, `ScheduleCancel`, `ScheduleList`,
`ThreadAdd`, `ThreadUpdate`, `ThreadClose`, `ThreadList`, `WatchList`,
`SourceList`, `AttachSession`, `DetachSession`, `ReloadAgents`, and `Shutdown`.
Responses are tagged by `status` (`ok` or `err`).

Agent requests carry a run token: the session token from
`<home>/sessions/<agent_id>.token`, or an explicit `KAIRO_RUN_TOKEN`. The daemon
authorizes the token against the active run and revokes it when the run ends;
`kairo run finish` also removes the session file. `DrainInbox` is authorized
against the active run: it can absorb only same-entity or free-entity events and
never an event locked or claimed by another run.

The socket rejects a second live daemon on the same path; a stale socket is
removed only when connecting reports a refused connection or the file
disappeared. On drop, only the socket inode owned by that server is removed.

## Scheduler and rhythm

`fire_due_schedules` runs in an immediate transaction. Each schedule stores a
structured `ScheduleSpec`:

- `cron { expr, timezone }`;
- `every { min_secs, max_secs, active_hours, timezone }`, where the daemon picks
  a random interval inside the range;
- `window { start, end, days, timezone }`, a local time window that repeats on
  the selected days.

For each due schedule the daemon inserts an event with a deterministic dedup key,
then advances the spec or disables a one-shot. Cron expressions accept 5, 6, or 7
fields. Five-field expressions keep Unix OR semantics for restricted
day-of-month/day-of-week fields. All rhythm is evaluated in the agent timezone:
`local` by default, `UTC`, or a fixed offset.

### Config schedules

At daemon startup, and after a hot reload, the daemon syncs every `[[schedules]]`
entry declared in `agent.toml`. Rows use the deterministic ID
`cfg:<agent_id>:<schedule_id>`, `wakeup_depth = 0` (so they do not consume the
agent's wakeup chain), and no creating run.

- An enabled row with the same spec keeps its `next_run_at`.
- New rows and rows whose spec changed or were re-enabled receive a new
  `next_run_at`.
- A `cfg:<agent_id>:*` row that no longer has a matching entry is set to
  `enabled = 0`; config schedules for a removed agent are disabled as well.
  Rows with `sch_*` IDs are never touched.

`schedule_cancel` rejects IDs starting with `cfg:` with `forbidden`; an agent
cannot silence the operator's pulse through IPC.

### Watcher loop

The daemon checks due watchers on the same poll cadence. A watcher row advances
its `next_check_at`, runs `cmd` with the operator shell restrictions, and stores
`last_hash`, `last_excerpt`, and `last_checked_at`. A trigger creates an event
with the configured `event_type` and payload, which enters normal triage. While
an agent is offline, watcher checks advance without enqueueing events.

### Source loop

The daemon checks due sources on the same cadence. A source run receives the
current cursor through `KAIRO_SOURCE_CURSOR` and stdin, executes `cmd` with the
source shell restrictions, and parses stdout as NDJSON. Each event line is
validated against the configured agents; unknown agents are ignored with a
warning. Events and an optional cursor directive commit in one transaction. A
non-zero exit produces no events and no cursor change. A cursor directive after
the 100th event is ignored so the cursor never skips discarded events; a source
must emit at most 100 events or a `{"cursor": ...}` line after each batch. If
stdout exceeds 256 KiB, it is truncated and the whole run is discarded as a
failure, with zero events emitted and the cursor preserved. At most 100 events,
16 KiB per payload, and a 4 KiB cursor are accepted per run. Sources are resynced
on `ReloadAgents`, and `kairo source list` reads their state through the
`SourceList` IPC request.

## Threads

Threads are persistent working state scoped to an agent and optionally an
entity. They store title, status, priority, next step, notes, and timestamps.
`kairo thread add|update|close|list` talks to the daemon over IPC using the
session token. Open threads are part of every Partner Context Brief, so a
partner resumes goals and blockers across wakes and sessions.

## Memory and hygiene

Memories are scoped to an agent and optionally to an entity. FTS5 search spans
the agent's memories; a query with no searchable terms falls back to recent
memories. TTLs expire memories lazily, and confidence is validated on write.

Memory hygiene runs on `daemon.hygiene_cron` or on demand with
`kairo hygiene run`. It archives expired memories, consolidates recent
duplicates with the configured `[llm]` model, records a `hygiene` run, and fires
`on_digest_ready`. A merged global memory is accepted only when every archived
memory in the batch is global, so entity data never leaks into global scope.
