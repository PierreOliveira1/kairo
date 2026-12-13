# CLI reference

`kairo` is the only binary. `kairo daemon start` runs the daemon; every other
subcommand is the operator or agent CLI and talks to the daemon over the Unix
socket.

## Global options

These options are accepted before or after a subcommand:

| Option | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--home <PATH>` | `KAIRO_HOME` | `$KAIRO_HOME`, else `~/.kairo` | Kairo home |
| `--socket <PATH>` | `KAIRO_SOCKET` | `<home>/daemon.sock` | Daemon IPC socket |
| `--run-token <TOKEN>` | `KAIRO_RUN_TOKEN` | — | Session token for agent commands; the environment value is hidden in help output |

`--help` and `--version` are provided by `clap`.

`--agent <AGENT_ID>` is not global: `next`, `wait`, `mem`, `schedule`, and
`run` accept it to resolve `<home>/sessions/<AGENT_ID>.token`. If
`KAIRO_RUN_TOKEN` is set, it always wins, `--agent` is ignored, and `next`,
`wait`, and admin commands are blocked.

## Admin command gate

If `KAIRO_RUN_TOKEN` is present in the environment (including an empty value),
the following commands fail with the admin-gate error and exit code 1:

- `init`
- `install`
- `upgrade`
- `attach`
- `detach`
- `daemon`
- `emit`
- `hygiene`
- `cost`
- `agent create`
- `agent role`
- `agent delete`
- `agent pause`
- `agent resume`

`kairo next` and `kairo wait` are also rejected while the variable is set: a run
cannot start a second session. Use the run you already own.

## Commands

### `kairo init`

Creates the Kairo home layout, the SQLite database, a working `config.toml`, and
`agents/example/agent.toml`. It is idempotent: existing files are not
overwritten. A newly created home directory receives mode `0700`.

Output: `initialized home=<path>`

### `kairo install`

```
kairo install [--client claude|agents|all] [--dir <PATH>]
```

Installs the conversational `kairo` skill and initializes the Kairo home
idempotently. `--client` defaults to `all` and selects the target:

- `claude`: `~/.claude/skills/kairo/SKILL.md`
- `agents`: `~/.agents/skills/kairo/SKILL.md`
- `all` (default): both locations

`--dir <PATH>` overrides `--client` and installs directly to
`<PATH>/kairo/SKILL.md`. Running the command again is safe and keeps the home
idempotent.

### `kairo upgrade`

```
kairo upgrade [--check] [--version <TAG>]
```

Downloads the matching release asset from the Kairo GitHub Releases, verifies
its SHA-256 checksum against `checksums.txt`, and replaces the current `kairo`
binary.

- `--check` reports whether an update is available without installing it.
- `--version <TAG>` installs a specific release, for example `v0.1.0`.

The command is blocked by the admin gate while `KAIRO_RUN_TOKEN` is present in
the environment.

### `kairo daemon start [--once] [--background]`

Starts the daemon loop. `--once` processes one drain of all currently eligible
events and exits. `--background` spawns a detached daemon logging to
`<home>/daemon.log` and waits up to 5 seconds for `Ping` readiness before
returning.

- Without `--once` or `--background`, prints `daemon started home=<path>`, runs
  until `SIGINT` or `SIGTERM`, then prints `daemon stopped`.
- With `--once`, prints `processed=<N>`.

The daemon loads `config.toml` and all agents, opens the database, binds the IPC
socket, and syncs declarative schedules. It fails when configuration is invalid
or when another live daemon owns the socket.

### `kairo daemon status`

Reports whether the daemon is running for the current home and socket. It reads
the live IPC socket and does not start a new daemon.

### `kairo daemon stop`

Sends `Shutdown` over IPC and waits for a graceful stop. It is blocked while
`KAIRO_RUN_TOKEN` is present in the environment.

### `kairo emit`

```
kairo emit --agent <AGENT_ID> --type <EVENT_TYPE>
           [--entity <ENTITY_ID>] [--dedup <KEY>]
           [--priority <I64>] [--json <PAYLOAD>]
```

- `--agent` must match a configured agent.
- `--type` is an arbitrary event type string (for example `message` or `timer`).
- `--entity` scopes the event and its entity lock.
- `--dedup` deduplicates by `(agent_id, dedup_key)`; the unique constraint is in
  SQLite.
- `--priority` defaults to `50`; higher values are claimed first.
- `--json` defaults to `{}` and must be valid JSON.

Output: `id=<event_id> status=queued` or `status=deduplicated`.

### `kairo next`

```
kairo next --agent <AGENT_ID> [--json]
```

Non-blocking claim of the next ready event for a live session. It requires a
live daemon.

- If nothing is ready, prints `NO_EVENTS` and exits `0`.
- Otherwise it claims the event, writes the session token to
  `<home>/sessions/<AGENT_ID>.token` (`0600`, directory `0700`), and prints the
  `run_id`, `agent`, and `lease_secs` followed by the full prompt. The token
  itself is never printed. With `--json`, the same data is printed as a JSON
  object.
- If a run is already active for the agent, it fails with `active_run_exists`
  and does not extend the previous lease. Close the previous run with
  `kairo run finish --agent <AGENT_ID> --status done|waiting|escalated --summary "<handoff>"`
  before claiming another event.

The claim uses `session.lease_secs` (`10..=86400`, default `300`).

### `kairo wait`

```
kairo wait --agent <AGENT_ID> [--timeout <DUR>] [--json]
```

Blocking variant of `next`. It waits until an event or timer is ready and then
claims it with the same output and token behavior. `--timeout` defaults to `60`
seconds, with a maximum of `3600` seconds. On timeout it prints `NO_EVENTS` and
exits `0`.

`kairo wait` has the same `active_run_exists` behavior as `next`.

`mem`, `schedule`, and `run` are agent commands: they require a live daemon and
a valid run token (an explicit `KAIRO_RUN_TOKEN`, or `--agent` to read the
session token). They never open SQLite directly.

### `kairo mem query`

```
kairo mem query <QUERY> [--agent <AGENT_ID>] [--entity <ENTITY_ID>]
                       [--limit <N>]
```

Searches FTS5 for the run's agent. The default limit is `5`; the daemon clamps
it to `1..=50`. With `--entity`, results are filtered to that entity. Without
it, the search spans all of the agent's memories. A query with no searchable
terms falls back to recent memories. Output is one line per memory:
`<id> [<kind>] (<entity|global>) <content>`, or `no memories`.

### `kairo mem put`

```
kairo mem put --kind <fact|preference|decision|lesson>
              [--agent <AGENT_ID>] [--entity <ENTITY_ID>] [--ttl <DUR>]
              [--confidence <F>] <CONTENT>
```

- Content must be non-empty after trimming and at most 4096 characters.
- `--confidence` defaults to `0.8` and must be finite in `[0, 1]`.
- `--ttl` accepts `s`, `m`, `h`, or `d` suffixes (`30m`, `24h`, `7d`); the value
  must be greater than zero.
- Without `--entity`, the run's entity is used (or global when the run is
  global).
- The source run id is recorded.

Output: `id=<memory_id> status=saved`.

### `kairo schedule add`

```
kairo schedule add [--agent <AGENT_ID>] [--in <DUR> | --cron <EXPR>]
                   --type <EVENT_TYPE> --reason <REASON>
                   [--entity <ENTITY_ID>] [--json <PAYLOAD>]
```

Exactly one of `--in` and `--cron` is required. `--in` uses the same duration
syntax as TTL (`1s`, `15m`, `24h`). `--cron` accepts 5, 6, or 7 fields in UTC.

- `--json` must be a JSON value and is limited to 16 KiB; when it is an object
  without a `reason`, the `--reason` value is added.
- Without `--json`, the payload is `{"reason":"<reason>"}`.
- Without `--entity`, the run's entity is used.
- The new event's `wakeup_depth` is the current depth plus one and must not
  exceed the agent's `max_wakeups_chain`.

Output: `id=<schedule_id> next_run_at=<epoch_ms>`.

Schedules created here use `sch_*` IDs. Declarative schedules from
`agent.toml` use `cfg:*` IDs and are managed by the operator.

### `kairo schedule cancel`

`kairo schedule cancel <ID> [--agent <AGENT_ID>]` disables an enabled schedule
of the run's agent. Output: `id=<id> status=cancelled`.

IDs starting with `cfg:` are operator configuration and cannot be cancelled
over IPC; the daemon returns `forbidden`. Edit `agent.toml` and restart the
daemon to remove that pulse.

### `kairo schedule list`

```
kairo schedule list [--agent <AGENT_ID>]
```

Lists enabled schedules of the run's agent, ordered by `next_run_at`. Config
schedules appear with their `cfg:<agent_id>:<schedule_id>` ID. Output is
`no schedules` or a table:

```
ID  NEXT_RUN_AT  TYPE  ENTITY  CRON
```

`CRON` is `-` for one-shot schedules.

### `kairo run heartbeat`

```
kairo run heartbeat [--agent <AGENT_ID>]
```

Renews the lease of the active session run explicitly. Any session call also
renews the lease; this command exists for a session that is doing long local
work between Kairo calls. If the lease already expired, the token is revoked and
the daemon returns `lease_expired`.

### `kairo run finish`

```
kairo run finish [--agent <AGENT_ID>]
                 --status <done|waiting|escalated> --summary <SUMMARY>
```

Completes the current run. In a session, the run is completed in SQLite
immediately, the entity lock is released, the session token file is removed, and
the command prints `run_id=<id> status=<status> more_events=<n>`. A positive
`more_events` invites another `kairo next`. This is also how a session clears
`active_run_exists`.

The summary is whitespace-normalized and limited to 300 characters.

### `kairo agent create`

```
kairo agent create <ID> [--role <TEXT> | --role-file <PATH>]
                        [--pulse <CRON>] [--pulse-reason <TEXT>]
                        [--delivery pull|wake] [--wake-cmd <CMD>]
                        [--always-on]
```

Creates `agents/<ID>/agent.toml`, `workspaces/<ID>/`, and optionally
`agents/<ID>/ROLE.md`, then sends `ReloadAgents` so the daemon picks the agent
up without a restart.

- `--role` or `--role-file` writes `ROLE.md`.
- `--pulse` adds a declarative `[[schedules]]` entry with `cron = <CRON>`;
  `--pulse-reason` sets its reason.
- `--delivery` defaults to `pull`; use `--wake-cmd` with `wake`.
- `require_attach` is written as `true`, so the agent waits for `kairo attach`.
  `--always-on` writes `false` instead.

### `kairo agent role`

```
kairo agent role <ID> [--set <TEXT> | --file <PATH> | --stdin]
```

With no update flag, prints `agents/<ID>/ROLE.md`. With one of `--set`, `--file`,
or `--stdin`, replaces it. The role is injected as `# Role` in the run prompt and
returned whole by `kairo attach`.

### `kairo agent delete`

`kairo agent delete <ID>` removes the agent, detaches any live session, sends
`ReloadAgents`, and disables the agent's orphan `cfg:*` schedules.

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

The other commands output `agent=<id> mode=<mode>`.

### `kairo attach`

```
kairo attach <ID> [--pid <PID>] [--wake-cmd <CMD>] [--json]
```

Registers a live session for the agent in `session_attachments`, tied to the
host session PID. The PID is detected automatically by walking up past `sh -c`
and `bash -c` subshells; `--pid` overrides the detection. `--wake-cmd` overrides
the agent's wake command for this attachment.

The command returns the resume package:

- `ROLE.md`;
- the last 5 runs;
- the 10 most recent memories;
- active schedules;
- pending events.

With `--json`, the package is printed as a JSON object. When the host PID exits,
the daemon removes the attachment automatically and the agent goes `offline`.

### `kairo detach`

`kairo detach <ID>` removes the live attachment explicitly. An agent with
`require_attach = true` then goes `offline`; wakes are suppressed and its cron
pulses are skipped.

### `kairo runs tail`

```
kairo runs tail [--agent <ID>] [--limit <N>]
```

Lists the most recent runs (default limit `20`), newest `started_at` first.
Output starts with:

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

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Command succeeded |
| `1` | Runtime error: configuration, database, IPC, active run, invalid state |
| `2` | `clap` usage error |

## Environment variables

| Variable | Used by | Meaning |
| --- | --- | --- |
| `KAIRO_HOME` | CLI/daemon/wake command | Kairo home |
| `KAIRO_SOCKET` | CLI/daemon/wake command | IPC socket path |
| `KAIRO_RUN_TOKEN` | CLI | Explicit run token; its presence triggers the admin gate and blocks `next`/`wait` |
| `KAIRO_AGENT_ID` | wake command | Current agent id |
| `KAIRO_EVENT_ID` | wake command | Event id that triggered the wake |
| `KAIRO_EVENT_TYPE` | wake command | Event type (also present in the stdin JSON) |
| `KAIRO_ENTITY_ID` | wake command | Entity id, when the event is entity-scoped |
| `KAIRO_PENDING_COUNT` | wake command | Ready events for the agent at wake time |

`[llm].api_key_env` names an additional daemon environment variable, for example
`OPENAI_API_KEY`. Its name must not start with `KAIRO_`.
