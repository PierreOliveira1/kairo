# Configuration reference

Kairo reads two TOML sources from the Kairo home:

```
<KAIRO_HOME>/
├── config.toml              # daemon behavior and optional model access
├── agents/
│   └── <agent-id>/
│       ├── agent.toml       # identity, session, budget, triage, schedules, hooks
│       └── ROLE.md          # optional role text, injected as # Role
├── skills/
├── workspaces/
├── sessions/
│   └── <agent-id>.token     # 0600, written by kairo next/wait
├── kairo.db
└── daemon.sock
```

`kairo init` creates a working `config.toml` and
`agents/example/agent.toml` without overwriting existing files. `kairo install`
does the same and also writes the conversational skill for Claude Code or the
agents directory. The daemon does not start with invalid configuration: loading
is strict and errors are surfaced.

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
| `hygiene_cron` | string or absent | absent | When present, a valid 5/6/7-field cron expression in UTC |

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
| `price_in_per_mtok` | USD per million input tokens, used by `kairo cost report` |
| `price_out_per_mtok` | USD per million output tokens, used by `kairo cost report` |

Kairo never stores the key in `config.toml` or in SQLite. The daemon resolves
`api_key_env` from its own environment at request time. When `[llm]` is absent,
model-based triage and memory hygiene are unavailable; the deterministic
prefilter and circuit breakers still run.

## `agent.toml`

Each agent lives in `agents/<directory>/agent.toml`. `kairo agent list` and the
daemon load all files under `agents/*/agent.toml`.

### Identity

```toml
[agent]
id = "example"
mode = "active"
workspace = "workspaces/example"
skills = ["skills/core-always-on.md", "skills/memory-hygiene.md"]
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `agent.id` | yes | — | 1–64 characters: `A-Z`, `a-z`, `0-9`, `_`, `-` |
| `agent.mode` | no | `"active"` | `"active"` or `"paused"` |
| `agent.workspace` | yes | — | Absolute or relative to `<KAIRO_HOME>`; cannot contain `..`, be the home or an ancestor of it, or overlap `<home>/sessions` or `<home>/agents` |
| `agent.skills` | no | `[]` | Paths absolute or relative to `<KAIRO_HOME>` |

`kairo agent pause <id>` and `kairo agent resume <id>` persist an override in
SQLite. A paused agent releases no work.

### Role

`agents/<id>/ROLE.md` is optional identity text: who the agent is, what it owns,
and how it should approach work. It is not a hard rule engine. The daemon
injects it as `# Role` into the run prompt and `kairo attach` returns it whole.

`kairo agent create --role <TEXT>` or `--role-file <PATH>` writes the file, and
`kairo agent role <id> --set|--file|--stdin` shows or replaces it. Manual agents
can omit `ROLE.md`; the prompt then has no `# Role` section.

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

### Session delivery

```toml
[session]
delivery = "pull"
lease_secs = 300
wake_cooldown_secs = 10
# Required only for delivery = "wake":
# wake_cmd = "tmux send-keys -t kairo 'kairo next --agent {{agent_id}}' Enter"
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `delivery` | no | `"pull"` | `"pull"` or `"wake"` |
| `wake_cmd` | when `delivery = "wake"` | absent | Operator shell command template; only `{{agent_id}}` is substituted; must return quickly (killed after 15 s) |
| `wake_cooldown_secs` | no | `10` | Minimum seconds between wake commands for the same agent |
| `lease_secs` | no | `300` | Session lease in seconds; must be within `10..=86400` (24 h) |
| `require_attach` | no | `false` for manual files; `true` for agents created by `kairo agent create` | When `true`, the agent is `offline` until `kairo attach`; wakes are suppressed and cron pulses are skipped |

`wake_cmd` runs through `/bin/sh -c` with a cleared environment and its own
process group. The daemon dispatches it asynchronously: it does not block the
daemon loop, and each agent has at most one wake in flight. The command must
return quickly, because it is killed after 15 seconds. Do not use a blocking
command that waits for the agent's turn or stays attached to the session; use a
fire-and-forget trigger.

Only `{{agent_id}}` is substituted, and the value must match
`^[A-Za-z0-9_-]{1,64}$`. Event metadata is passed through `KAIRO_AGENT_ID`,
`KAIRO_EVENT_ID`, `KAIRO_EVENT_TYPE`, `KAIRO_ENTITY_ID`,
`KAIRO_PENDING_COUNT`, `KAIRO_HOME`, and `KAIRO_SOCKET`, plus the event JSON on
stdin. Untrusted fields such as `event_type`, `entity_id`, and the payload are
never interpolated into the command.

Examples:

```toml
# Type into a tmux pane; send-keys returns immediately.
wake_cmd = "tmux send-keys -t kairo 'kairo next --agent {{agent_id}}' Enter"

# Or fire a fast webhook with a 5 s client cap.
wake_cmd = "curl -fsS -m 5 -X POST https://ops.example.com/kairo/wake"
```

The command is fired only when a triaged event is ready, the agent is not
paused, no session run is active, and `wake_cooldown_secs` has elapsed. It does
not claim the event; the woken session calls `kairo next`.

`lease_secs` accepts `10` to `86400` seconds (24 hours) and defaults to `300`.

`require_attach` defaults to `false` in hand-written files for backward
compatibility. `kairo agent create` writes `true` so the agent only runs while a
session is attached; pass `--always-on` to write `false` instead. While an agent
with `require_attach = true` has no live attachment, the daemon suppresses
wakes, skips its cron pulses, and leaves externally emitted events queued until
the next `kairo attach`.

### Session tokens

`kairo next` and `kairo wait` write the active run token to
`<home>/sessions/<agent_id>.token` (directory `0700`, file `0600`). The token is
never printed by `next` or `wait`. Agent commands accept `--agent <id>` to
resolve that token; if `KAIRO_RUN_TOKEN` is present, it always wins, `--agent` is
ignored, and admin commands are blocked.

### Triage

`[triage]` is optional:

```toml
[triage]
enabled = true
model = "gpt-4.1-mini"
prefilter_cmd = "./classify.sh"
```

| Key | Type | Rules |
| --- | --- | --- |
| `enabled` | boolean | Turns model and prefilter triage on or off for this agent |
| `model` | string, optional | Overrides `[llm].model` for triage requests |
| `prefilter_cmd` | string, optional | Operator shell command; exit `10` means ignore, exit `0` continues, any other result logs a warning and continues |

The prefilter runs through `/bin/sh -c` with a cleared environment and a
10-second timeout. It receives the event JSON on stdin. Model triage is
available only when `[llm]` is configured; without it, the deterministic
prefilter and circuit breakers still apply.

The triage model answers with strict JSON:

```json
{"decision":"ignore|defer|execute_fast|escalate","reason":"...","defer_minutes":null,"response":null}
```

- `ignore`: finish with `ignored`.
- `defer`: return the event to the queue; `defer_minutes` is clamped to
  `1..=1440`, default `15`.
- `execute_fast`: finish as done with the model's short response.
- `escalate`: mark the event ready for the live session to claim.

Triage budgets: the prefilter has a 10-second timeout, and the model request has
a bounded timeout and output size. The API key comes from `[llm].api_key_env`.

### Proactive schedules

`agent.toml` may declare repeatable cron pulses:

```toml
[[schedules]]
id = "daily-pipeline-check"
cron = "0 13 * * 1-5"
event_type = "proactive_check"
entity = "team:growth"                  # optional
reason = "Review stalled leads and open campaigns"
payload_json = '{"source":"config"}'    # optional
enabled = true                          # default
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `id` | yes | — | 1–64 characters of `A-Z`, `a-z`, `0-9`, `_`, `-`; unique per agent ignoring case |
| `cron` | yes | — | 5, 6, or 7 fields in UTC |
| `event_type` | yes | — | Non-empty |
| `entity` | no | absent | Entity scope for the event and its lock |
| `reason` | no | absent | Added to an object payload that has no `reason` field |
| `payload_json` | no | absent | Valid JSON, at most 16 KiB |
| `enabled` | no | `true` | Whether the schedule is active |

At startup, before firing due schedules, the daemon upserts every entry with the
deterministic ID `cfg:<agent_id>:<schedule_id>`, `wakeup_depth = 0`, and no
creating run. `wakeup_depth = 0` means config pulses do not count against
`budget.max_wakeups_chain`.

Sync is idempotent:

- An enabled entry with the same `cron` keeps its existing `next_run_at`.
- A new entry, a changed `cron`, or a re-enabled entry gets a new
  `next_run_at`.
- Removing an entry and restarting the daemon sets `enabled = 0` on that
  `cfg:*` row only. Config schedules for a removed agent are disabled as well.
  Schedules created with `kairo schedule add` (`sch_*`) are preserved.
- `kairo schedule cancel` refuses `cfg:*` IDs with `forbidden`; the operator
  owns those pulses.

`kairo schedule list` shows config schedules with their `cfg:*` IDs.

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

## Validation behavior

- `config.toml` and `agent.toml` are validated when loaded.
- Unknown enum values, missing required keys, invalid IDs, invalid cron
  expressions, invalid durations, unsafe workspace paths, invalid schedule
  entries, and unsafe `api_key_env` names are configuration errors.
- Schedule errors: an invalid or duplicate `id`, an invalid cron expression, an
  empty `event_type`, or a `payload_json` that is not valid JSON or exceeds
  16 KiB.
- `load_all_agents` reads directories in sorted order and ignores directories
  without `agent.toml`.
