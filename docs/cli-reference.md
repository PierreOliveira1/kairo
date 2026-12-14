# CLI reference

`kairo` is the only binary. `kairo daemon start` runs the daemon; every other
subcommand is the operator or agent CLI and talks to the daemon over the Unix
socket.

## Global options

| Option | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--home <PATH>` | `KAIRO_HOME` | `$KAIRO_HOME`, else `~/.kairo` | Kairo home |
| `--socket <PATH>` | `KAIRO_SOCKET` | `<home>/daemon.sock` | Daemon IPC socket |
| `--run-token <TOKEN>` | `KAIRO_RUN_TOKEN` | — | Session token for agent commands; the environment value is hidden in help output |

`--help` and `--version` are provided by `clap`.

`--agent <AGENT_ID>` is not global: `next`, `wait`, `inbox`, `mem`, `schedule`,
`run`, `thread`, and `attach` use it to resolve
`<home>/sessions/<AGENT_ID>.token`. If `KAIRO_RUN_TOKEN` is set, it always wins,
`--agent` is ignored, and `next`, `wait`, and admin commands are blocked.

## Admin command gate

If `KAIRO_RUN_TOKEN` is present in the environment (including an empty value),
the following commands fail with the admin-gate error and exit code 1:

- `init`
- `install`
- `upgrade`
- `daemon`
- `emit`
- `hygiene`
- `cost`
- `agent create`
- `agent role`
- `agent delete`
- `agent pause`
- `agent resume`
- `attach`
- `detach`
- `watch add`
- `watch remove`
- `source add`
- `source remove`

`kairo next` and `kairo wait` are also rejected while the variable is set: a run
cannot start a second session. Use the run you already own. `watch list`,
`source list`, `thread list`, and `runs tail` are read-only and stay available.

## Commands

### `kairo init`

Creates the Kairo home layout, the SQLite database, a working `config.toml`, and
`agents/example/agent.toml`. It is idempotent: existing files are not
overwritten. A newly created home directory receives mode `0700`.

Output: `initialized home=<path>`

### `kairo install`

```
kairo install [--client claude|codex|antigravity|opencode|agents|all]
              [--dir <PATH>]
```

Installs the conversational `kairo` skill and initializes the Kairo home
idempotently. `--client` defaults to `all`:

- `claude`: `~/.claude/skills/kairo/SKILL.md`
- `codex`: `~/.codex/skills/kairo/SKILL.md`
- `antigravity`: `~/.gemini/config/skills/kairo/SKILL.md`
- `opencode`: `~/.config/opencode/skills/kairo/SKILL.md`
- `agents`: `~/.agents/skills/kairo/SKILL.md`
- `all`: every location above

`--dir <PATH>` changes the root used for the skill location. Running the
command again is safe and keeps the home idempotent.

Output: one `installed <path>` line per target.

### `kairo upgrade`

```
kairo upgrade [--check] [--version <TAG>]
```

`--check` reports whether a newer release exists. A real upgrade downloads the
matching asset, verifies its SHA-256 checksum, replaces the binary, and refreshes
installed skills. Blocked by the admin gate.

### `kairo daemon start [--once] [--background]`

Starts the daemon loop. `--once` processes one drain of all currently eligible
events and exits. `--background` detaches the daemon, writes logs to
`<home>/daemon.log`, and returns once the socket answers.

- Without `--once` or `--background`, prints `daemon started home=<path>`, runs
  until `SIGINT` or `SIGTERM`, then prints `daemon stopped`.
- With `--once`, prints `processed=<N>`.

The daemon loads `config.toml` and all agents, opens the database, binds the IPC
socket, syncs declarative schedules and watchers, and starts the watcher loop. It
fails when configuration is invalid or when another live daemon owns the socket.

### `kairo daemon status`

Reports whether the daemon is running for the current home and socket. Output:
`daemon status=running`. Exits 1 when no daemon answers.

### `kairo daemon stop`

Sends `Shutdown` over IPC and waits for a graceful stop. Output:
`daemon stopped`. Blocked while `KAIRO_RUN_TOKEN` is present.

### `kairo emit`

```
kairo emit --agent <AGENT_ID> --type <EVENT_TYPE>
           [--entity <ENTITY_ID>] [--dedup <KEY>]
           [--priority <I64>] [--json <PAYLOAD>]
```

- `--agent` must match a configured agent.
- `--type` is an arbitrary event type string.
- `--entity` scopes the event and its entity lock.
- `--dedup` deduplicates by `(agent_id, dedup_key)`.
- `--priority` defaults to `50`; higher values are claimed first.
- `--json` defaults to `{}` and must be valid JSON.

Output: `id=<event_id> status=queued` or `status=deduplicated`.

### `kairo next`

```
kairo next --agent <AGENT_ID> [--json]
```

Non-blocking claim of the next ready event (and any same-entity burst) for a
live session. It requires a live daemon.

- If nothing is ready, prints `NO_EVENTS` and exits `0`.
- Otherwise it claims the primary event plus up to
  `session.coalesce_max_events - 1` additional ready events for the same
  `(agent, entity)`, writes the session token to
  `<home>/sessions/<AGENT_ID>.token` (`0600`, directory `0700`), and prints the
  run id, agent, lease, and the full Partner Context Brief. The token is never
  printed. With `--json`, the same data is printed as a JSON object without the
  token.
- If a run is already active, it fails with `active_run_exists` and does not
  extend the previous lease. Close the previous run with
  `kairo run finish --agent <AGENT_ID> --status done|waiting|escalated --summary "<handoff>"`
  before claiming another event.

Global events (no entity) are claimed one at a time and are not coalesced;
`kairo inbox` can still absorb them.

The claim uses `session.lease_secs` (default `1800`). The daemon renews it while
the attached session PID is alive.

### `kairo wait`

```
kairo wait --agent <AGENT_ID> [--timeout <DUR>] [--json]
```

Blocking variant of `next`. It waits until an event, timer, or watcher trigger is
ready and then claims it with the same output and token behavior. `--timeout`
defaults to `60` seconds, with a maximum of `3600` seconds. On timeout it prints
`NO_EVENTS` and exits `0`.

`kairo wait` has the same `active_run_exists` and entity-coalescing behavior as
`next`.

### `kairo inbox`

```
kairo inbox --agent <AGENT_ID> [--json]
```

Absorbs pending events into the active run without creating a new run. It
requires the active run token. The daemon returns events for the same entity as
the claimed event and events whose entity is free, never taking a lock held by
another run. Text output prints escaped untrusted-event blocks, or `NO_EVENTS`
when nothing is available; `--json` prints the same result as JSON. Every event
absorbed by `inbox` closes atomically with `kairo run finish`. Served by the
`DrainInbox` IPC request.

`inbox`, `mem`, `schedule`, `run`, and `thread` are agent commands: they require
a live daemon and a valid run token (an explicit `KAIRO_RUN_TOKEN`, or `--agent`
to read the session token). They never open SQLite directly.

### `kairo mem query`

```
kairo mem query <QUERY> [--agent <AGENT_ID>] [--entity <ENTITY_ID>]
                       [--limit <N>]
```

Searches FTS5 for the run's agent. The default limit is `5`; the daemon clamps it
to `1..=50`. With `--entity`, results are filtered to that entity. Output is one
line per memory: `<id> [<kind>] (<entity|global>) <content>`, or `no memories`.

### `kairo mem put`

```
kairo mem put --kind <fact|preference|decision|lesson>
              [--agent <AGENT_ID>] [--entity <ENTITY_ID>] [--ttl <DUR>]
              [--confidence <F>] <CONTENT>
```

- Content must be non-empty after trimming and at most 4096 characters.
- `--confidence` defaults to `0.8` and must be finite in `[0, 1]`.
- `--ttl` accepts `s`, `m`, `h`, or `d` suffixes; the value must be greater than
  zero.
- Without `--entity`, the run's entity is used, or global when the run is global.

Output: `id=<memory_id> status=saved`.

### `kairo schedule add`

```
kairo schedule add [--agent <AGENT_ID>]
                   [--in <DUR> | --at <TIME> | --between <START..END> | --cron <EXPR>]
                   --type <EVENT_TYPE> --reason <REASON>
                   [--entity <ENTITY_ID>] [--json <PAYLOAD>]
```

Exactly one of `--in`, `--at`, `--between`, and `--cron` is required.

- `--in`: composite duration such as `1h30m`, `2d4h`, or `45m`.
- `--at`: `"14:30"` or `"tomorrow 09:15"` in local time when `agent.timezone`
  is omitted, otherwise in the agent timezone.
- `--between`: a time window such as `"09:00..12:00"`, interpreted in the agent
  timezone (local by default); the daemon picks a time inside it.
- `--cron`: a 5, 6, or 7-field expression. It follows `agent.timezone`: local
  when the agent was created by `kairo agent create`, but UTC when
  `agent.timezone` is omitted for backward compatibility.

`--at` and `--between` use local time even when `agent.timezone` is omitted.
`kairo agent create` writes `timezone = "local"`, so cron is local for new
agents. The payload is validated, limited to 16 KiB, and receives the `--reason`
value when it is an object without a `reason`. Output:
`id=<schedule_id> next_run_at=<epoch_ms>`.

### `kairo schedule cancel`

`kairo schedule cancel <ID> [--agent <AGENT_ID>]` disables an enabled schedule
of the run's agent. Output: `id=<id> status=cancelled`.

IDs starting with `cfg:` are operator configuration and cannot be cancelled
over IPC; the daemon returns `forbidden`. Edit `agent.toml` and let the daemon
resync.

### `kairo schedule list`

```
kairo schedule list [--agent <AGENT_ID>]
```

Lists enabled schedules of the run's agent in local time, ordered by
`next_run_at`. Config schedules appear with their `cfg:<agent_id>:<schedule_id>`
ID. One-shot schedules show `-` for the cron/spec column.

Output is `no schedules` or a table:

```
ID  NEXT_RUN_AT  TYPE  ENTITY  RHYTHM
```

`NEXT_RUN_AT` is readable local time with offset and a relative hint, for example
`2026-12-14 14:30 +01:00 (in 1h30m)`.

### `kairo run heartbeat`

```
kairo run heartbeat [--agent <AGENT_ID>]
```

Renews the lease of the active session run explicitly. Any session call also
renews the lease, and the daemon renews automatically while the attached PID is
alive. If the lease already expired, the token is revoked and the daemon returns
`lease_expired`.

### `kairo run finish`

```
kairo run finish [--agent <AGENT_ID>]
                 --status <done|waiting|escalated> --summary <SUMMARY>
```

Completes the current run. In a session, the run and every event claimed by it
are completed in SQLite immediately, the entity lock is released, the session
token file is removed, and the command prints
`run_id=<id> status=<status> more_events=<n>`. A positive `more_events` invites
another `kairo next`. This is also how a session clears `active_run_exists`. A
crash or lease expiry returns every claimed event to `pending`.

The summary is whitespace-normalized and limited to 300 characters.

### `kairo agent create`

```
kairo agent create <ID> [--role <TEXT> | --role-file <PATH>]
                        [--every <RANGE>] [--window <WINDOW>]
                        [--active-hours <WINDOW>] [--timezone <TZ>]
                        [--pulse <CRON>] [--pulse-reason <TEXT>]
                        [--delivery pull|wake] [--wake-cmd <CMD>]
                        [--always-on]
```

Creates `agents/<ID>/agent.toml`, `workspaces/<ID>/`, and optionally
`agents/<ID>/ROLE.md`, then sends `ReloadAgents` without restarting the daemon.

- `--role` or `--role-file` writes `ROLE.md`.
- `--every` creates an organic schedule such as `"45m..90m"`;
  `--active-hours` limits it, for example `"08:30-20:00"`.
- `--window` creates a daily window such as `"09:00-12:00"`.
- `--timezone` accepts `"local"` (default), `"UTC"`, or an offset such as
  `"+01:00"`. New agents are written with `timezone = "local"`.
- `--pulse` adds a cron schedule instead.
- `--delivery` defaults to `pull`; use `--wake-cmd` with `wake`.
- `require_attach` is written as `true`, so the agent waits for `kairo attach`.
  `--always-on` writes `false` instead.

Output: `agent=<id> created`.

### `kairo agent role`

```
kairo agent role <ID> [--set <TEXT> | --file <PATH> | --stdin]
```

With no update flag, prints `agents/<ID>/ROLE.md`. With one of `--set`, `--file`,
or `--stdin`, replaces it. The role is injected as `# Role` and returned whole by
`kairo attach`.

### `kairo agent delete`

`kairo agent delete <ID>` removes the agent, detaches any live session, sends
`ReloadAgents`, and disables the agent's orphan `cfg:*` schedules and config
watchers.

### `kairo agent list|pause|resume`

| Command | Behavior |
| --- | --- |
| `kairo agent list` | Lists configured agents with status, pending count, last run, and role summary |
| `kairo agent pause <ID>` | Persists mode `paused` for the agent |
| `kairo agent resume <ID>` | Persists mode `active` for the agent |

`agent list` columns are `ID  STATUS  PENDING  LAST_RUN  ROLE`, or `no agents`.
`STATUS` is one of:

- `online`: a live session is attached;
- `offline`: `require_attach = true` and no session is attached;
- `active`: an always-on agent without a live attachment;
- `paused`: the agent mode is `paused`.

### `kairo attach`

```
kairo attach <ID> [--pid <PID>] [--wake-cmd <CMD>] [--json]
```

Registers a live session for the agent in `session_attachments`, tied to the host
session PID. The PID is detected automatically by walking up past `sh -c` and
`bash -c` subshells; `--pid` overrides the detection.

The command chooses the wake channel in this order:

1. `--wake-cmd` on the attach command;
2. a `session.wake_cmd` already configured in `agent.toml` with
   `delivery = "wake"` (`wake=config`);
3. auto-detection of OpenCode through `OPENCODE_SESSION_ID` or a single session
   in the current directory, or tmux (`wake=auto(...)`);
4. otherwise `wake=pull`, and the session uses `kairo wait`.

The selected channel uses the built-in `kairo wake-driver` without a shell. Wake
commands receive `KAIRO_WAKE_MODE=wake` for a normal wake and `steer` for a
high-priority event that arrives during an active run when `session.steer_enabled`
is true and `priority >= session.steer_min_priority`; stdin JSON carries the
same `"mode"`. `kairo wake-driver opencode` uses `"delivery":"steer"` in that
mode, injecting before the next model call and pointing the session at
`kairo inbox`.

The command returns the Partner Context Brief plus the resume package:

- `# Now` in local time, `# Role`, `# Open Threads`, `# Recent Memories`,
  `# Active Watchers & Rhythm`, `# Skill Catalog`, and `# Event`;
- the last 5 runs;
- the 10 most recent memories;
- enabled watchers and active schedules;
- pending events.

With `--json`, the package is printed as a JSON object. When the host PID exits,
the daemon removes the attachment automatically and the agent goes `offline`.

### `kairo detach`

`kairo detach <ID>` removes the live attachment explicitly. An agent with
`require_attach = true` then goes `offline`; wakes, pulses, and watchers are
paused, and external events stay queued.

### `kairo watch add`

```
kairo watch add <AGENT> [--id <WID>] --cmd "<check>" --every <DUR>
                  [--mode on_change|non_empty] [--type <EVENT_TYPE>]
                  [--entity <ID>] [--reason "<TEXT>"]
                  [--active-hours "<WINDOW>"] [--emit-initial]
```

Adds an ambient watcher and hot-reloads the agent. The default mode is
`on_change`; `--type` defaults to `watcher_triggered`. `--every` requires at
least `10s`. The command costs zero tokens while idle and emits only when the
mode triggers. Operator command; blocked while `KAIRO_RUN_TOKEN` is present.

### `kairo watch remove`

`kairo watch remove <WATCHER_ID>` removes a watcher and hot-reloads the agent.
Operator command; blocked while `KAIRO_RUN_TOKEN` is present.

### `kairo watch list`

`kairo watch list [--agent <ID>]` lists watchers with ID, agent, interval, mode,
next check, and last result. Read-only.

### `kairo source add`

```
kairo source add [--id <ID>] --cmd "<COMMAND>" --every <DUR>
```

Adds a global multi-agent event source and hot-reloads the daemon. `--every`
requires at least `5s`. Sources are shared: each NDJSON line on stdout names the
target `agent`, so one source can route events to several partners.

The command runs through the operator shell with `env_clear()`, a 30-second
timeout, its own process group, and bounded 256 KiB stdout. It receives
`KAIRO_SOURCE_ID` and `KAIRO_SOURCE_CURSOR`, plus
`{"source_id","cursor"}` on stdin. Up to 100 event lines per run are accepted,
with a 16 KiB payload each and an optional 4 KiB cursor; events and cursor commit
atomically. A cursor directive after the 100th event line is ignored, and a run
whose stdout exceeds 256 KiB is discarded with zero events and the cursor
unchanged. Operator command; blocked while `KAIRO_RUN_TOKEN` is present.

### `kairo source remove`

`kairo source remove <ID>` removes a source and hot-reloads the daemon. IDs
starting with `cfg:` are configuration-managed and are refused; edit
`config.toml` instead. Operator command; blocked while `KAIRO_RUN_TOKEN` is
present.

### `kairo source list`

`kairo source list [--all]` shows `ID`, `ENABLED`, `EVERY`, `CURSOR`, `CMD`.
Without `--all`, disabled entries are hidden.
Read-only; inside a run it is served by the `SourceList` IPC request.

### `kairo thread add`

```
kairo thread add --agent <ID> --title "<TITLE>"
                 [--priority low|normal|high] [--entity <ID>]
                 [--next-step "<TEXT>"] [--notes "<TEXT>"]
```

Creates a persistent thread. Output: `id=<thread_id> status=open`.

### `kairo thread update`

```
kairo thread update --agent <ID> <THREAD_ID>
                    [--status open|waiting|blocked|done]
                    [--priority low|normal|high]
                    [--next-step "<TEXT>"] [--notes "<TEXT>"]
```

Updates a thread. Closing through update or `kairo thread close` keeps the record
for history.

### `kairo thread close`

`kairo thread close --agent <ID> <THREAD_ID>` marks a thread `done`.

### `kairo thread list`

`kairo thread list --agent <ID> [--all]` lists open, waiting, and blocked
threads. `--all` includes closed threads.

### `kairo runs tail`

```
kairo runs tail [--agent <ID>] [--limit <N>]
```

Lists the most recent runs (default limit `20`), newest `started_at` first. Output
starts with:

```
ID  AGENT  STATUS  STAGE  TOKENS_IN  TOKENS_CACHED  TOKENS_OUT  COST_USD  STARTED_AT  FINISHED_AT
```

`FINISHED_AT` is `-` while a run is unfinished. Empty output is `no runs`.

### `kairo hygiene run [--agent <ID>]`

Runs memory hygiene immediately for one agent or for all configured agents, in
sorted agent-id order. Requires `[llm]` in `config.toml`. Output per agent:

```
agent=<id> expired=<n> archived=<n> merged=<n> cost=<f>
```

Errors abort the command with exit code 1.

### `kairo cost report`

```
kairo cost report [--days <N>] [--agent <ID>]
```

`--days` defaults to `7` and must be `>= 1`; `--days 0` is a usage error.
Aggregates runs with `started_at >= now - days` grouped by agent and stage.
Output is `no runs` or:

```
AGENT  STAGE  RUNS  TOKENS_IN  TOKENS_CACHED  TOKENS_OUT  COST_USD
...
TOTAL  -  <runs>  <tokens_in>  <tokens_cached>  <tokens_out>  <cost>
```

Costs are printed with six decimal places.

## Partner Context Brief

`kairo next`, `kairo wait`, and `kairo attach` return:

- `# Now`: local date, time, timezone, and offset;
- `# Role`: the escaped `ROLE.md` content;
- `# Open Threads`: open, waiting, and blocked threads;
- `# Recent Memories`: recent durable memories;
- `# Active Watchers & Rhythm`: enabled watchers and upcoming pulses;
- `# Skill Catalog`: configured skill files;
- `# Event`: the primary claimed event and its untrusted payload;
- `# Additional Queued Events (N)`: coalesced events for the same entity, each
  with its untrusted payload.

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Command succeeded |
| `1` | Runtime error: configuration, database, IPC, active run, invalid state |
| `2` | `clap` usage error |

## Environment variables

| Variable | Used by | Meaning |
| --- | --- | --- |
| `KAIRO_HOME` | CLI/daemon | Kairo home |
| `KAIRO_SOCKET` | CLI/daemon | IPC socket path |
| `KAIRO_RUN_TOKEN` | CLI | Explicit run token; its presence triggers the admin gate and blocks `next`/`wait` |
| `KAIRO_AGENT_ID` | wake command | Current agent id |
| `KAIRO_EVENT_ID` | wake command | Event id that triggered the wake |
| `KAIRO_EVENT_TYPE` | wake command | Event type |
| `KAIRO_ENTITY_ID` | wake command | Entity id, when scoped |
| `KAIRO_PENDING_COUNT` | wake command | Ready events for the agent at wake time |
| `KAIRO_WAKE_MODE` | wake command | `wake` for a normal wake, `steer` for an active-run steer |

`[llm].api_key_env` names an additional daemon environment variable, for example
`OPENAI_API_KEY`. Its name must not start with `KAIRO_`.
