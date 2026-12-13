# CLI reference

`kairo` is the only binary. Its behavior is selected by `argv[0]` (tool shim) or
by the first subcommand (operator/agent CLI and daemon).

## Global options

These options are accepted before or after a subcommand:

| Option | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--home <PATH>` | `KAIRO_HOME` | `$KAIRO_HOME`, else `~/.kairo` | Kairo home |
| `--socket <PATH>` | `KAIRO_SOCKET` | `<home>/daemon.sock` | Daemon IPC socket |
| `--run-token <TOKEN>` | `KAIRO_RUN_TOKEN` | — | Ephemeral token for agent commands; the environment value is hidden in help output |

`--help` and `--version` are provided by `clap`.

`--agent <AGENT_ID>` is not global: session commands (`next`, `wait`, `exec`,
`mem`, `schedule`, and `run finish`) accept it to resolve
`<home>/sessions/<AGENT_ID>.token`. If `KAIRO_RUN_TOKEN` is set, it always wins,
`--agent` is ignored, and `next`, `wait`, and admin commands are blocked.

## Admin command gate

If `KAIRO_RUN_TOKEN` is present in the environment (including an empty value),
the following commands fail with the admin-gate error and exit code 1:

- `init`
- `daemon`
- `emit`
- `vault`
- `hygiene`
- `cost`
- `approvals approve`
- `approvals reject`
- `agent pause`
- `agent mode`

`kairo next` and `kairo wait` are also rejected while the variable is set: a run
cannot start a second session. Use the run you already own.

The gate is defense in depth, not a same-UID security boundary. See
[security.md](security.md).

## Commands

### `kairo init`

Creates the Kairo home layout and initializes the SQLite database. It is
idempotent: existing `config.toml`, `runners.toml`, `agent.toml`, and skill
files are not overwritten. A newly created home directory receives mode `0700`.

Output: `initialized home=<path>`

### `kairo daemon start [--once]`

Starts the daemon loop. `--once` processes one drain of all currently eligible
events and exits.

- Without `--once`, prints `daemon started home=<path>`, runs until `SIGINT` or
  `SIGTERM`, then prints `daemon stopped`.
- With `--once`, prints `processed=<N>`.

The daemon loads `config.toml`, `runners.toml`, and all agents, opens the
database, and binds the IPC socket. It fails when configuration is invalid or
when another live daemon owns the socket.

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
- `--json` defaults to `{}` and must be valid JSON. Any JSON value is accepted
  and re-serialized before storage.

Output: `id=<event_id> status=queued` or `status=deduplicated`.

### `kairo agent`

| Command | Behavior |
| --- | --- |
| `kairo agent list` | Lists configured agents with effective mode, pending event count, and workspace |
| `kairo agent pause <ID>` | Persists mode `paused` for the agent |
| `kairo agent mode <ID> <MODE>` | Persists an override where `MODE` is `paused`, `observe`, `draft`, `supervised`, or `autonomous` |

`agent list` output starts with `ID  MODE  PENDING  WORKSPACE`, or `no agents`.
The other commands output `agent=<id> mode=<mode>`.

### `kairo runs tail`

```
kairo runs tail [--agent <ID>] [--limit <N>]
```

Lists the most recent runs (default limit `20`), newest `started_at` first.
Output starts with:

```
ID  AGENT  STATUS  STAGE  RUNNER  TOKENS_IN  TOKENS_CACHED  TOKENS_OUT  COST_USD  STARTED_AT  FINISHED_AT
```

`FINISHED_AT` is `-` while a run is unfinished. Empty output is `no runs`.

### `kairo next`

```
kairo next --agent <AGENT_ID> [--json]
```

Non-blocking claim of the next ready event for a live session. It requires a
live daemon.

- If nothing is ready, prints `NO_EVENTS` and exits `0`.
- Otherwise it claims the event, writes the session token to
  `<home>/sessions/<AGENT_ID>.token` (`0600`, directory `0700`), and prints the
  `run_id`, `agent`, and `lease_secs` followed by the full prompt. With
  `--json`, the same data is printed as a JSON object.
- If the agent uses `delivery = "cli"`, it fails with `delivery_mismatch`. Use
  the headless runner for that agent instead.
- If a run is already active for the agent, it fails with `active_run_exists`
  and does not extend the previous lease. Close the previous run with
  `kairo run finish --agent <AGENT_ID> --status done|waiting|escalated --summary "<handoff>"`
  before claiming another event.

The claim uses `session.lease_secs` (`10..=86400`, default `300`), not
`daemon.lease_secs`.

### `kairo wait`

```
kairo wait --agent <AGENT_ID> [--timeout <DUR>] [--json]
```

Blocking variant of `next`. It waits until an event or timer is ready and then
claims it with the same output and token behavior. `--timeout` defaults to `60`
seconds, with a maximum of `3600` seconds. On timeout it prints `NO_EVENTS` and
exits `0`.

`kairo wait` has the same `delivery_mismatch` and `active_run_exists` behavior
as `next`.

### `kairo exec`

```
kairo exec [--agent <AGENT_ID>] -- <TOOL> [ARGS...]
```

Executes a tool declared by the agent (`[tools.<name>]`) through the daemon:
policy engine, vault secret injection, rate limits, and SHA-256 approvals. The
`--` separator is required before the tool name. This path does not use PATH
shims and does not start `claude -p`.

The response contract is the same as tool shims:

| Result | stdout/stderr | Exit code |
| --- | --- | --- |
| Executed | Tool stdout and stderr are forwarded | The tool's exit code |
| Approval pending | `STATUS=APPROVAL_PENDING id=<id> reason=<reason>` | `75` |
| Policy denied | `STATUS=POLICY_DENIED reason=<reason>` | `126` |
| Outcome unknown (timeout) | `STATUS=UNKNOWN` and a warning that the tool may have run | `124` |

### `kairo run heartbeat`

```
kairo run heartbeat [--agent <AGENT_ID>]
```

Renews the lease of the active session run explicitly. Any session IPC also
renews the lease; this command exists for a session that is doing long local
work between Kairo calls. If the lease already expired, the token is revoked and
the daemon returns `lease_expired`.

### Agent IPC commands

`mem`, `schedule`, and `run finish` require a live daemon and a valid run token:
either `KAIRO_RUN_TOKEN`, or `--agent <AGENT_ID>` to read
`<home>/sessions/<AGENT_ID>.token` when `KAIRO_RUN_TOKEN` is not set. They never
open SQLite directly.

#### `kairo mem query`

```
kairo mem query <QUERY> [--agent <AGENT_ID>] [--entity <ENTITY_ID>]
                       [--limit <N>]
```

Searches FTS5 for the run's agent. The default limit is `5`; the daemon clamps it
to `1..=50`. With `--entity`, results are filtered to that entity. Without it,
the search spans all of the agent's memories. A query with no searchable terms
falls back to recent memories. Output is one line per memory:
`<id> [<kind>] (<entity|global>) <content>`, or `no memories`.

#### `kairo mem put`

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

#### `kairo schedule add`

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

#### `kairo schedule cancel`

`kairo schedule cancel <ID> [--agent <AGENT_ID>]` disables an enabled schedule
of the run's agent. Output: `id=<id> status=cancelled`.

IDs starting with `cfg:` are operator configuration and cannot be cancelled
over IPC; the daemon returns `forbidden`. Edit `agent.toml` and restart the
daemon to remove that pulse.

#### `kairo schedule list`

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

#### `kairo run finish`

```
kairo run finish [--agent <AGENT_ID>]
                 --status <done|waiting|escalated> --summary <SUMMARY>
```

Records the structured completion handoff for the current run.

- Headless run (`KAIRO_RUN_TOKEN`): the daemon uses the handoff only when the
  runner exits with code 0. Output: `status=recorded`.
- Session run (`--agent`): the run is completed in SQLite immediately, the
  entity lock is released, the session token file is removed, and the command
  prints `run_id=<id> status=<status> more_events=<n>`. A positive
  `more_events` invites another `kairo next`. This is also how a session clears
  `active_run_exists`.

The summary is whitespace-normalized and limited to 300 characters.

### `kairo vault`

| Command | Behavior |
| --- | --- |
| `kairo vault init` | Creates a new empty vault; fails if the file already exists |
| `kairo vault set <KEY>` | Reads the secret from stdin (trailing CR/LF trimmed) and stores it |
| `kairo vault list` | Prints key names only, or `no secrets` |
| `kairo vault delete <KEY>` | Removes a key; fails when it does not exist |

The passphrase comes from `KAIRO_VAULT_PASSPHRASE` or from a private file
pointed to by `KAIRO_VAULT_KEY_FILE`. Key names must match
`[A-Za-z_][A-Za-z0-9_]*` and be at most 128 characters.

Outputs:

- init: `status=initialized path=<path>`
- set: `key=<KEY> status=saved`
- delete: `key=<KEY> status=deleted`

### `kairo approvals`

#### `kairo approvals list`

```
kairo approvals list [--agent <ID>]
                     [--status <pending|approved|rejected|expired|executed>]
                     [--limit <N>]
```

Lists approvals newest first (default limit `20`). Output is `no approvals` or:

```
ID  AGENT  TOOL  RISK  STATUS  CREATED_AT  SUMMARY
```

#### `kairo approvals show <ID>`

Prints key/value lines for one approval: `id`, `agent`, `run_id`, `tool`,
`argv_json`, `payload_hash`, `risk`, `status`, `summary`, and `result_json`
(`-` when absent).

#### `kairo approvals approve <ID>`

Approves and executes a pending approval:

1. The approval must be `pending`.
2. The SHA-256 hash of `(agent_id, tool_name, argv_json)` must match
   `payload_hash`; a mismatch rejects the approval.
3. The agent and tool must still be configured, and tool secrets must pass the
   interpreter check.
4. The approval is claimed atomically (`pending` → `approved`), and the hash and
   `argv` are validated again from the claimed row.
5. The tool runs directly in the daemon with `env_clear`, the workspace as
   `HOME`, and a timeout of `min(agent.budget.timeout_secs, 60)` seconds.
6. stdout/stderr are truncated with spillover, the approval becomes `executed`,
   an audit row is recorded, and an `approval_executed` event is enqueued.

Execution failure is stored as `{"error":"..."}` in `result_json`, the approval
still becomes `executed`, and the command exits non-zero. Output on success:
`id=<id> status=executed exit_code=<code>`.

#### `kairo approvals reject <ID> --reason <REASON>`

Rejects a pending approval and stores `{"reason":"..."}`. Output:
`id=<id> status=rejected`.

### `kairo hygiene run [--agent <ID>]`

Runs memory hygiene immediately for one agent or for all configured agents, in
sorted agent-id order. Requires a configured hygiene runner. Output per agent:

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

## Tool shims (`argv[0]`)

Before `clap` runs, `main` inspects `argv[0]`. If its basename is not `kairo`
(case-insensitive, with `.exe` stripped), it is treated as a tool shim.

Requirements:

- `KAIRO_SOCKET` and `KAIRO_RUN_TOKEN` must be present and non-empty.
- The tool name must be declared by the run's agent and exposed as a symlink in
  the run's private `bin` directory.
- The daemon authorizes the run token and evaluates policy.

The shim sends `ExecTool` and handles the response:

| Response | stdout/stderr | Exit code |
| --- | --- | --- |
| `executed` | Tool stdout and stderr are forwarded | The tool's exit code |
| `approval_pending` | stdout: `STATUS=APPROVAL_PENDING id=<id> reason=<reason>` | `75` |
| `policy_denied` | stderr: `STATUS=POLICY_DENIED reason=<reason>` | `126` |
| IPC timeout | stderr says the tool may have executed | `124` |
| IPC error, missing env, invalid response | Error or denial message | `126` |

A successful tool can return any exit code, including non-zero values; shims do
not rewrite it.

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Command succeeded (shim / `kairo exec`: tool exited 0) |
| `1` | Runtime error: configuration, database, IPC, policy gate, invalid state |
| `2` | `clap` usage error |
| `75` | Shim / `kairo exec`: approval pending |
| `124` | Shim / `kairo exec`: timeout with an unknown outcome; the tool may have executed |
| `126` | Shim / `kairo exec`: policy denied, missing credentials, or IPC/protocol error |

## Environment variables

| Variable | Used by | Meaning |
| --- | --- | --- |
| `KAIRO_HOME` | CLI/daemon | Kairo home |
| `KAIRO_SOCKET` | CLI/daemon/shim | IPC socket path |
| `KAIRO_RUN_TOKEN` | CLI/shim | Ephemeral agent run token; its presence triggers the admin gate and blocks `next`/`wait` |
| `KAIRO_AGENT_ID` | sandboxed child / wake command | Current agent id |
| `KAIRO_RUN_ID` | sandboxed child | Current run id |
| `KAIRO_EVENT_ID` | wake command | Event id that triggered the wake |
| `KAIRO_EVENT_TYPE` | wake command | Event type (also present in the stdin JSON) |
| `KAIRO_ENTITY_ID` | wake command | Entity id, when the event is entity-scoped |
| `KAIRO_PENDING_COUNT` | wake command | Ready events for the agent at wake time |
| `KAIRO_VAULT_PASSPHRASE` | vault | Vault passphrase |
| `KAIRO_VAULT_KEY_FILE` | vault | File containing the vault passphrase; must be private (`0600`, owned by the current user) |
| `KAIRO_BIN` | daemon | Binary used to create tool shims; defaults to the current executable |
| `LANG` | tools | Forwarded to tool processes when set in the daemon environment |

CLI runner credentials are copied only for names listed in `env_passthrough`;
`KAIRO_*` names are rejected in that list. Sandboxed runs receive only the
variables documented in [security.md](security.md).
