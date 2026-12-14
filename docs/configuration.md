# Configuration reference

Kairo reads two TOML sources from the Kairo home:

```
<KAIRO_HOME>/
├── config.toml              # daemon behavior, optional model access, global sources
├── agents/
│   └── <agent-id>/
│       ├── agent.toml       # identity, timezone, session, budget, triage, schedules, watchers, hooks
│       └── ROLE.md          # partner mission, judgment, initiative, and limits
├── skills/
├── workspaces/
├── sessions/
│   └── <agent-id>.token     # 0600, written by kairo next/wait
├── kairo.db                 # schema v5
└── daemon.sock
```

`kairo init` and `kairo install` create a working `config.toml` and
`agents/example/agent.toml` without overwriting existing files. The daemon does
not start with invalid configuration: loading is strict and errors are surfaced.
Schema v5 stores `events.claimed_by_run` and `events.steered_at` for coalesced
and steered events, with `idx_events_claimed_run`.

## `config.toml`

```toml
[daemon]
poll_interval_ms = 500
lease_secs = 60
heartbeat_secs = 20
max_concurrent_runs = 4
log_format = "pretty"
hygiene_cron = "0 3 * * *"
```

| Key | Type | Default | Rules |
| --- | --- | --- | --- |
| `poll_interval_ms` | integer | `500` | Must be `>= 1` |
| `lease_secs` | integer | `60` | Must be `>= 1` |
| `heartbeat_secs` | integer | `20` | Must be `>= 1` and `heartbeat_secs * 2 <= lease_secs` |
| `max_concurrent_runs` | integer | `4` | Must be `>= 1` |
| `log_format` | string | `"pretty"` | `"pretty"` or `"json"` |
| `hygiene_cron` | string or absent | absent | When present, a valid 5/6/7-field cron expression |

Logs always go to **stderr**. `log_format = "json"` emits one JSON object per
line; `"pretty"` is human-readable.

### `[llm]`

`[llm]` is optional. It configures the OpenAI-compatible model used by cheap
triage and memory hygiene:

```toml
[llm]
base_url = "https://api.example.com/v1"
api_key_env = "OPENAI_API_KEY"
model = "gpt-4.1-mini"
price_in_per_mtok = 0.4
price_out_per_mtok = 1.6
```

| Key | Meaning |
| --- | --- |
| `base_url` | Base URL of the OpenAI-compatible endpoint |
| `api_key_env` | Name of the daemon environment variable that holds the API key; the name must not start with `KAIRO_` |
| `model` | Model name used by triage and hygiene |
| `price_in_per_mtok` | USD per million input tokens |
| `price_out_per_mtok` | USD per million output tokens |

Kairo never stores the key in `config.toml` or in SQLite. The daemon resolves
`api_key_env` from its own environment at request time. When `[llm]` is absent,
model-based triage and memory hygiene are unavailable; the deterministic
prefilter and circuit breakers still run.

### `[[sources]]`

Sources are global, multi-agent channels managed by the daemon. One source polls
a shared inbox, bot, issue tracker, or script and routes each NDJSON event to a
named agent. This is different from `[[watchers]]`: a watcher belongs to one
agent and detects output changes, while a source is shared and keeps its own
cursor.

```toml
[[sources]]
id = "team-inbox"
cmd = "team-inbox drain --format ndjson"
every = "30s"
enabled = true
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `id` | yes | — | 1–64 characters of `A-Z`, `a-z`, `0-9`, `_`, `-` |
| `cmd` | yes | — | Non-empty operator command |
| `every` | yes | — | Simple duration such as `30s`, `5m`, or `1h`; minimum `5s` |
| `enabled` | no | `true` | Whether the daemon checks it |

Sources declared here are synced with deterministic `cfg:<id>` IDs and resynced
on `ReloadAgents`. Removing an entry disables its `cfg:*` row; `kairo source
remove` refuses `cfg:*` IDs. Sources created with `kairo source add` use their
own IDs and remain until removed.

Edits to `config.toml` take effect after a daemon restart or a hot reload
triggered by any reload command, such as `kairo source add`,
`kairo source remove`, `kairo agent create`, `kairo agent role`,
`kairo agent delete`, `kairo watch add`, or `kairo watch remove`.

#### Source protocol

The command runs through a controlled operator shell with `env_clear()` and
receives `PATH`, `HOME`, `LANG`, `KAIRO_HOME`, `KAIRO_SOURCE_ID`, and
`KAIRO_SOURCE_CURSOR`. Stdin is a JSON object:

```json
{"source_id":"team-inbox","cursor":"2026-12-14T09:00:00Z"}
```

Stdout is NDJSON. Each event line may target any configured agent:

```json
{"agent":"sre-partner","type":"message","entity":"incident:42","dedup":"inbox:42","priority":80,"payload":{"text":"Deploy failed"}}
```

An optional cursor directive advances the source cursor:

```json
{"cursor":"2026-12-14T10:00:00Z"}
```

Rules:

- Up to 100 event lines per run; each payload is at most 16 KiB.
- A cursor directive after the 100th event is ignored so the cursor never skips
  discarded events; emit at most 100 events per run or a `{"cursor": ...}` line
  after each batch.
- The cursor directive is at most 4 KiB.
- Events and the cursor commit in the same SQLite transaction.
- A non-zero exit produces no events and does not advance the cursor.
- If stdout exceeds 256 KiB, it is truncated and the whole run is discarded as a
  failure: zero events are emitted and the cursor is preserved.
- An event for an unknown agent is ignored with a warning.
- The command has a 30-second timeout, its own process group, and a 256 KiB
  stdout cap.
- `source add` and `source remove` are operator commands and are blocked while
  `KAIRO_RUN_TOKEN` is present; `source list` is read-only.

## `agent.toml`

Each agent lives in `agents/<directory>/agent.toml`. `kairo agent list` and the
daemon load all files under `agents/*/agent.toml`.

### Identity and timezone

```toml
[agent]
id = "example"
mode = "active"
workspace = "workspaces/example"
timezone = "local"
skills = ["skills/core-always-on.md", "skills/memory-hygiene.md"]
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `agent.id` | yes | — | 1–64 characters: `A-Z`, `a-z`, `0-9`, `_`, `-` |
| `agent.mode` | no | `"active"` | `"active"` or `"paused"` |
| `agent.workspace` | yes | — | Absolute or relative to `<KAIRO_HOME>`; cannot contain `..`, be the home or an ancestor, or overlap `<home>/sessions` or `<home>/agents` |
| `agent.timezone` | no | omitted | `"local"`, `"UTC"`, or a fixed offset such as `"+01:00"` or `"-05:00"`. When omitted, `every`, `window`, `--at`, and `--between` use local time, but `cron` stays UTC for backward compatibility |
| `agent.skills` | no | `[]` | Paths absolute or relative to `<KAIRO_HOME>` |

`kairo agent pause <id>` and `kairo agent resume <id>` persist an override in
SQLite. A paused agent releases no work.

`kairo agent create` writes `timezone = "local"` by default. A hand-written or
migrated `agent.toml` may omit `agent.timezone`; in that case `cron` remains in
UTC for backward compatibility, while `every`, `window`, `--at`, and `--between`
use local time. Set `timezone = "local"` explicitly to make cron local too.

### Budget and circuit breakers

```toml
[budget]
max_usd_per_day = 10.0
max_wakeups_chain = 3
cooldown_secs = 0
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `budget.max_usd_per_day` | no | `10.0` | Finite and `>= 0` |
| `budget.max_wakeups_chain` | no | `3` | Maximum wakeup depth for events created by the agent |
| `budget.cooldown_secs` | no | `0` | Minimum delay between execute runs for the same entity |

The daily budget window starts at UTC midnight. A violation fires
`on_budget_exceeded` and returns the event to the queue until the next UTC day.
`max_wakeups_chain` limits schedule-created and agent-created follow-ups;
declarative config schedules use `wakeup_depth = 0` and do not consume it.

### Session behavior

```toml
[session]
delivery = "pull"
lease_secs = 1800
wake_cooldown_secs = 10
require_attach = true
coalesce_max_events = 10
steer_enabled = true
steer_min_priority = 80
# Required only for delivery = "wake" when no attach override is used:
# wake_cmd = "tmux send-keys -t kairo 'kairo next --agent {{agent_id}}' Enter"
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `delivery` | no | `"pull"` | `"pull"` or `"wake"` |
| `wake_cmd` | when `delivery = "wake"` | absent | Operator shell command template; only `{{agent_id}}` is substituted; killed after 15 s |
| `wake_cooldown_secs` | no | `10` | Minimum seconds between wake commands for the same agent |
| `lease_secs` | no | `1800` | Session lease in seconds; must be within `10..=86400` |
| `require_attach` | no | `false` | When true, the agent is `offline` without a live attachment |
| `coalesce_max_events` | no | `10` | Maximum events claimed together for one entity; `1..=50` |
| `steer_enabled` | no | `true` | Allow a high-priority event to steer an active run |
| `steer_min_priority` | no | `80` | Minimum event priority for a steer wake |

`kairo attach <id>` chooses the wake channel in this order: `--wake-cmd`; a
`session.wake_cmd` already configured in `agent.toml` with `delivery = "wake"`
(`wake=config`); auto-detection of OpenCode through `OPENCODE_SESSION_ID` or a
single session in the current directory, or tmux (`wake=auto(...)`); otherwise
`wake=pull`. The selected channel uses the built-in `kairo wake-driver` when
possible.

The daemon renews the lease automatically while the attached session PID is
alive. `kairo run heartbeat` remains available for explicit renewal, but it is not
required during long tasks.

Wake commands receive `KAIRO_WAKE_MODE=wake` for a normal wake and
`KAIRO_WAKE_MODE=steer` for a steer wake; the JSON on stdin carries the same
`"mode"`.

### Burst coalescing and live steering

`kairo next` and `kairo wait` claim the primary event plus up to
`coalesce_max_events - 1` additional ready events for the same `(agent, entity)`.
The brief lists the companions under `# Additional Queued Events (N)`, with each
payload inside the escaped untrusted event boundary. `kairo run finish` closes
the whole group atomically; a crash or lease expiry returns every claimed event
to `pending`.

Global events (no entity) are claimed one at a time and are not coalesced;
`kairo inbox` can still absorb them.

With `steer_enabled = true`, an event whose priority is at least
`steer_min_priority` and that arrives during an active run is marked with
`steered_at` and sends a steer wake instead of waiting for the run to end. The
OpenCode wake driver uses `"delivery":"steer"` to inject the notice before the
next model call and points the session at `kairo inbox`.

`kairo inbox --agent <id> [--json]` uses the active run token and the
`DrainInbox` IPC request to absorb pending events for the same entity or free
entities into the current run. It never takes a lock held by another run. Text
output contains escaped event blocks or `NO_EVENTS`; every absorbed event closes
atomically with `kairo run finish`. With `steer_enabled = false`, a
high-priority event stays queued for the next claim.

### Schedules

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

Each entry must set exactly one rhythm source: `cron`, `every`, or `window`.

| Key | Required | Rules |
| --- | --- | --- |
| `id` | yes | 1–64 characters of `A-Z`, `a-z`, `0-9`, `_`, `-`; unique per agent ignoring case |
| `event_type` | yes | Non-empty |
| `cron` | one of three | 5, 6, or 7 fields |
| `every` | one of three | Duration range such as `"45m..90m"`; must be positive |
| `window` | one of three | Time window such as `"09:00-12:00"` |
| `active_hours` | only with `every` | Time window such as `"08:30-20:00"` |
| `days` | only with `window` | `mon-fri`, `sat,sun`, or a comma-separated day list |
| `timezone` | no | Per-schedule override: `"local"`, `"UTC"`, or `±HH:MM`. Without a per-schedule or agent timezone, `cron` uses UTC, while `every` and `window` use local time |
| `entity` | no | Entity scope for the event and its lock |
| `reason` | no | Added to an object payload that has no `reason` field |
| `payload_json` | no | Valid JSON, at most 16 KiB |
| `enabled` | no | Default `true` |

At startup and after a hot reload, the daemon upserts every entry with the
deterministic ID `cfg:<agent_id>:<schedule_id>`, `wakeup_depth = 0`, and no
creating run. `wakeup_depth = 0` means config pulses do not count against
`budget.max_wakeups_chain`.

Sync is idempotent:

- An enabled entry with the same spec keeps its existing `next_run_at`.
- A new entry, a changed spec, or a re-enabled entry gets a new `next_run_at`.
- Removing an entry and reloading sets `enabled = 0` on that `cfg:*` row only.
  Config schedules for a removed agent are disabled as well. Schedules created
  with `kairo schedule add` (`sch_*`) are preserved.
- `kairo schedule cancel` refuses `cfg:*` IDs with `forbidden`; the operator owns
  those pulses.

`kairo schedule add` accepts:

- `--in <DURATION>`: composite duration such as `1h30m`, `2d4h`, or `45m`;
- `--at <TIME>`: `"14:30"` or `"tomorrow 09:15"` in local time when
  `agent.timezone` is omitted, otherwise in the agent timezone;
- `--between <START..END>`: a time window such as `"09:00..12:00"`, interpreted
  in the agent timezone (local by default);
- `--cron <EXPR>`: a 5/6/7-field expression.

`kairo schedule list` prints local times with offsets and a relative hint, for
example `2026-12-14 14:30 +01:00 (in 1h30m)`.

### Watchers

```toml
[[watchers]]
id = "api-health"
cmd = "curl -fsS https://api.example.com/health"
every = "5m"
mode = "on_change"
event_type = "watcher_triggered"
entity = "service:api"
reason = "Detect API health changes"
active_hours = "08:30-20:00"
emit_initial = false
enabled = true
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `id` | yes | — | 1–64 characters; unique per agent ignoring case |
| `cmd` | yes | — | Non-empty operator command |
| `every` | yes | — | Simple duration such as `5m`, `1h`, or `30s`; minimum `10s` |
| `mode` | no | `"on_change"` | `"on_change"` or `"non_empty"` |
| `event_type` | no | `"watcher_triggered"` | Non-empty event type |
| `entity` | no | absent | Entity scope for emitted events |
| `reason` | no | absent | Human-readable reason |
| `active_hours` | no | absent | Time window such as `"08:30-20:00"` |
| `emit_initial` | no | `false` | Emit once on the first observation |
| `enabled` | no | `true` | Whether the daemon checks it |

Watchers run in the daemon, cost zero tokens while idle, and wake the agent only
when `on_change` sees a new output hash or `non_empty` sees non-whitespace.
Stdout is capped at 16 KiB. `every` must be at least `10s`; the same minimum
applies to `kairo watch add`. Watcher commands are operator configuration and run
through a controlled `/bin/sh -c` with `env_clear()`, a 15-second timeout, and
their own process group. Because the environment is cleared, watcher commands
should use their own configuration or credential files instead of relying on
secrets in the daemon environment.

From the CLI:

```bash
kairo watch add <agent> [--id <wid>] --cmd "<check>" --every 5m \
  [--mode on_change|non_empty] [--type watcher_triggered] \
  [--entity <id>] [--reason "<text>"] [--active-hours "08:30-20:00"] \
  [--emit-initial]
kairo watch remove <watcher_id>
kairo watch list [--agent <id>]
```

`watch add` and `watch remove` are operator commands and are blocked while
`KAIRO_RUN_TOKEN` is present. `watch list` is read-only.

### Threads

Threads are persistent working state, managed over IPC with the session token:

```bash
kairo thread add --agent <id> --title "..." [--priority low|normal|high] \
  [--entity <id>] [--next-step "..."] [--notes "..."]
kairo thread update --agent <id> <thr_id> \
  [--status open|waiting|blocked|done] [--priority ...] \
  [--next-step "..."] [--notes "..."]
kairo thread close --agent <id> <thr_id>
kairo thread list --agent <id> [--all]
```

Open threads appear in every Partner Context Brief under `# Open Threads`.

### Triage

```toml
[triage]
enabled = true
model = "openai/gpt-4.1-mini"
# prefilter_cmd = "exit 0"
```

`enabled` turns on the optional model pass. `model` overrides the `[llm]` model
for triage. `prefilter_cmd` runs first: exit `10` means ignore, exit `0`
continues, and any other result logs a warning and continues.

### Hooks

```toml
[hooks]
on_escalation = "https://ops.example.com/kairo/escalation"
on_budget_exceeded = "https://ops.example.com/kairo/budget-exceeded"
on_run_failed = "https://ops.example.com/kairo/run-failed"
on_digest_ready = "cat > /var/log/kairo/digest.json"
```

All keys are optional. When the target starts with `http://` or `https://`,
Kairo sends a JSON `POST` with the envelope
`{"event":"<hook>","timestamp_ms":<ms>,"payload":{...}}`. Any other target is
executed with `/bin/sh -c` and receives the same envelope on stdin. Hook
execution is best-effort, uses a cleared environment, has a 15-second timeout,
and runs in its own process group. Failures only emit a warning. Targets come
from the operator's `agent.toml`, never from agent output.

## Durations and local time

Durations are composite and use `s`, `m`, `h`, and `d` units:

- `45m`, `1h30m`, `2d4h`, `90s`.

Time windows use `HH:MM-HH:MM` in `active_hours` and `HH:MM..HH:MM` for
`--between`. Days use `mon-fri`, `sat,sun`, or a comma-separated list.

`kairo agent create` writes `timezone = "local"` by default. When
`agent.timezone` is omitted in a hand-written or migrated file, `cron` is
evaluated in UTC for backward compatibility; `every`, `window`, `--at`, and
`--between` use the local timezone. To make cron local as well, set
`timezone = "local"` on the agent or on the individual schedule.

## Validation behavior

- `config.toml` and `agent.toml` are validated when loaded.
- Unknown enum values, missing required keys, invalid IDs, invalid timezones,
  invalid durations, invalid windows, invalid schedules, invalid watchers, and
  unsafe `api_key_env` names are configuration errors.
- Schedule errors: an invalid or duplicate `id`, more than one or no rhythm
  source, an invalid cron, window, duration range, or active-hours window, or an
  invalid payload.
- Watcher errors: an invalid or duplicate `id`, an empty `cmd`, an invalid
  duration or active-hours window, or an empty `event_type`.
- Source errors: an invalid or duplicate `id`, an empty `cmd`, an `every` below
  `5s`, or an invalid duration.
- `load_all_agents` reads directories in sorted order and ignores directories
  without `agent.toml`.
