# Configuration reference

Kairo reads three TOML sources from the Kairo home:

```
<KAIRO_HOME>/
├── config.toml          # daemon behavior
├── runners.toml         # runner catalog
├── agents/
│   └── <agent-id>/
│       └── agent.toml   # identity, budget, session, schedules, tools, policy, hooks
├── skills/
├── workspaces/
├── sessions/                # live session tokens (0700)
│   └── <agent-id>.token     # 0600, written by kairo next/wait
├── tmp/runs/<run_id>/
├── kairo.db
├── vault.enc
└── daemon.sock
```

`kairo init` creates a working `config.toml`, `runners.toml`, and
`agents/example/agent.toml` (with `[session] delivery = "pull"`) without
overwriting existing files. The daemon does not start with invalid
configuration: loading is strict and errors are surfaced.

## `config.toml`

```toml
[daemon]
poll_interval_ms = 500
lease_secs = 60
heartbeat_secs = 20
max_concurrent_runs = 4
log_format = "pretty"
hygiene_cron = "0 3 * * *"
hygiene_runner = "cheap"
max_tool_output_bytes = 4096
```

| Key | Type | Default | Rules |
| --- | --- | --- | --- |
| `poll_interval_ms` | integer | `500` | Must be `>= 1` |
| `lease_secs` | integer | `60` | Must be `>= 1` |
| `heartbeat_secs` | integer | `20` | Must be `>= 1` and `heartbeat_secs * 2 <= lease_secs` |
| `max_concurrent_runs` | integer | `4` | Must be `>= 1` |
| `log_format` | string | `"pretty"` | Exact `"json"` selects JSON logs; any other value selects compact logs |
| `hygiene_cron` | string or absent | absent | When present, must be a valid 5/6/7-field cron expression (UTC) |
| `hygiene_runner` | string or absent | absent | Name of an `openai_compat` runner used by hygiene |
| `max_tool_output_bytes` | integer | `4096` | Must be `>= 256`; the effective cap is 64 KiB |

`max_tool_output_bytes` is the configured truncation budget. Tool output is
truncated to the smaller of this value and 64 KiB, preserving roughly 60% of the
head and 30% of the tail, with the full text written to
`<workspace>/.kairo-output/`.

Logs always go to **stderr**. `log_format = "json"` emits one JSON object per
line; the compact format is human-readable.

## `runners.toml`

The file is a map of runner name to a tagged runner definition.

### CLI runner

```toml
[runners.claude]
kind = "cli"
command = "claude"
args = ["-p", "{{prompt}}", "--output-format", "stream-json", "--max-turns", "{{max_turns}}"]
usage_parser = "claude_stream_json"
env_passthrough = ["ANTHROPIC_API_KEY"]
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `kind` | yes | — | `"cli"` |
| `command` | yes | — | Binary name or path; resolved on the daemon `PATH` before the child runs |
| `args` | no | `[]` | Arguments passed directly, never through a shell |
| `usage_parser` | yes | — | `"claude_stream_json"`, `"opencode_json"`, or `"plain"` |
| `env_passthrough` | no | `[]` | Environment variable names copied from the daemon environment |

Template placeholders in `args` are replaced in a single pass:

| Placeholder | Value |
| --- | --- |
| `{{prompt}}` | The full run prompt |
| `{{max_turns}}` | `agent.runner.max_turns` |
| `{{run_id}}` | The current run id |
| `{{agent_id}}` | The current agent id |

Unknown placeholders are left literal. Inserted values are not re-rendered, so a
prompt containing `{{run_id}}` stays literal.

`env_passthrough` names starting with `KAIRO_` are rejected (case-insensitive).
CLI runner secrets come from the daemon environment, not from the vault.

### OpenAI-compatible runner

```toml
[runners.cheap]
kind = "openai_compat"
base_url = "https://api.example.com/v1"
api_key_secret = "LLM_FAST_KEY"
model = "gpt-4.1-mini"
price_in_per_mtok = 0.4
price_out_per_mtok = 1.6
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `kind` | yes | — | `"openai_compat"` |
| `base_url` | yes | — | Base URL used by the HTTP client |
| `api_key_secret` | yes | — | Vault key containing the bearer/API key |
| `model` | yes | — | Model name sent in the request |
| `price_in_per_mtok` | no | `0.0` | USD per million input tokens |
| `price_out_per_mtok` | no | `0.0` | USD per million output tokens |

This runner is used by triage and hygiene. In `delivery = "cli"`, the main
execution runner must be `kind = "cli"`; a missing or wrong kind fails the run.

## `agent.toml`

Each agent lives in `agents/<directory>/agent.toml`. `kairo agent list` and the
daemon load all files under `agents/*/agent.toml`.

### Identity and budget

```toml
[agent]
id = "example"
mode = "supervised"
workspace = "workspaces/example"
skills = ["skills/core-always-on.md", "skills/approval-brief.md"]

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 300
cooldown_secs = 0
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `agent.id` | yes | — | 1–64 characters: `A-Z`, `a-z`, `0-9`, `_`, `-` |
| `agent.mode` | yes | — | `paused`, `observe`, `draft`, `supervised`, `autonomous` |
| `agent.workspace` | yes | — | Absolute or relative to `<KAIRO_HOME>`; cannot be the home, an ancestor of it, `<home>/sessions`, `<home>/agents`, or a path inside either (checked at run time) |
| `agent.skills` | no | `[]` | Paths absolute or relative to `<KAIRO_HOME>` |
| `budget.max_usd_per_run` | yes | — | Finite and `>= 0` |
| `budget.max_usd_per_day` | yes | — | Finite and `>= 0` |
| `budget.max_wakeups_chain` | yes | — | Maximum wakeup depth for events created by the agent |
| `budget.timeout_secs` | yes | — | Must be `>= 1` |
| `budget.cooldown_secs` | no | `0` | Minimum delay between execute runs for the same entity |

`max_wakeups_chain` and `timeout_secs` are required fields. The daily budget
window starts at UTC midnight. A run or daily budget violation fires
`on_budget_exceeded`; a daily violation returns the event to the queue until the
next UTC day.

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
| `delivery` | no | `"pull"` | `"pull"`, `"wake"`, or `"cli"` |
| `wake_cmd` | when `delivery = "wake"` | absent | Operator shell command template; only `{{agent_id}}` is substituted; must return quickly (killed after 15 s) |
| `wake_cooldown_secs` | no | `10` | Minimum seconds between wake commands for the same agent |
| `lease_secs` | no | `300` | Session lease in seconds; must be within `10..=86400` (24 h) |

| Mode | Behavior |
| --- | --- |
| `pull` | A live session claims work with `kairo next` or `kairo wait`; the daemon never spawns a runner. |
| `wake` | Same as `pull`, plus the daemon runs `wake_cmd` when a triaged event is ready for an idle session. |
| `cli` | Headless: the daemon runs the `[runner]` CLI once per event. |

`[session]` and `[runner]` are both optional:

- `[session]` absent with `[runner]` present: effective delivery is `"cli"`, so
  pre-F6 configurations keep working.
- Both sections absent: `"pull"`.
- `delivery = "cli"`: `[runner]` is required.
- `delivery = "wake"`: `wake_cmd` is required.
- `kairo init` writes `[session] delivery = "pull"`.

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

### Session tokens

`kairo next` and `kairo wait` write the active run token to
`<home>/sessions/<agent_id>.token` (directory `0700`, file `0600`). Agent
commands accept `--agent <id>` to resolve that token when `KAIRO_RUN_TOKEN` is
not set. If `KAIRO_RUN_TOKEN` is present, it always wins, `--agent` is ignored,
and `kairo next`, `kairo wait`, and admin commands are blocked.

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
- Removing an entry (or an entire agent directory) and restarting the daemon sets
  `enabled = 0` on the orphaned `cfg:*` rows only. Schedules created with
  `kairo schedule add` (`sch_*`) are preserved.
- `kairo schedule cancel` refuses `cfg:*` IDs with `forbidden`; the operator
  owns those pulses.

`kairo schedule list` shows config schedules with their `cfg:*` IDs.

### Runner and triage

```toml
[triage]
runner = "cheap"
model = "gpt-4.1-mini"
prefilter_cmd = "./classify.sh"

[runner]
default = "claude"
fallback = "opencode"
max_turns = 20
```

`[runner]` is optional. It is required when
`[session].delivery = "cli"`; in `pull` and `wake` the daemon never spawns a
runner. `[triage]` remains available in every mode because triage is part of the
claim gate.

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `triage.runner` | yes inside `[triage]` | — | Must resolve to an `openai_compat` runner at runtime |
| `triage.model` | no | runner model | Overrides the model for triage requests |
| `triage.prefilter_cmd` | no | absent | Operator shell command; exit `10` means ignore, exit `0` continues, any other result logs a warning and continues |
| `runner.default` | yes inside `[runner]` | — | CLI runner name |
| `runner.fallback` | no | absent | Secondary CLI runner authorized for triage escalation |
| `runner.max_turns` | no | `20` | Must be `>= 1`; rendered as `{{max_turns}}` |

The triage LLM must answer with strict JSON:

```json
{"decision":"ignore|defer|execute_fast|escalate","runner":null,"reason":"...","defer_minutes":null,"response":null}
```

- `ignore`: finish with `ignored`.
- `defer`: return the event to the queue; `defer_minutes` is clamped to
  `1..=1440`, default `15`.
- `execute_fast`: finish as done with the model's short response.
- `escalate`: hand the event to the agent's execution path. In `cli` mode this
  runs a CLI runner; in `pull` and `wake` the event becomes ready
  (`triaged = 1`) for the session to claim. In `cli` mode, a suggested runner is
  accepted only if it is the agent's `runner.default` or `runner.fallback`;
  otherwise the default is used.

Triage budgets: prefilter timeout 10 s, LLM timeout
`min(budget.timeout_secs, 30)`, at most 512 output tokens. Failures in the vault,
HTTP request, or response parsing escalate the event instead of dropping it.

### Tools

```toml
[tools.git]
real_bin = "/usr/bin/git"

[tools.crm]
real_bin = "/usr/local/bin/crm"
env_from_vault = ["CRM_API_TOKEN"]
allow_interpreter = false
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `real_bin` | yes | — | Executable path |
| `env_from_vault` | no | `[]` | Vault key names injected only into the tool process |
| `allow_interpreter` | no | `false` | Required to give vault secrets to a generic interpreter |

Tool names must be 1–64 characters of `A-Z`, `a-z`, `0-9`, `.`, `_`, `-`; they
cannot be `.`, `..`, or `kairo` (case-insensitive), and duplicates ignoring case
are rejected. A tool with `env_from_vault` whose `real_bin` is a generic
interpreter is rejected at load time unless `allow_interpreter = true`. Both the
configured path and its canonical symlink target are checked.

Generic interpreter names are normalized to lowercase, with `.exe` and numeric
version suffixes removed. The recognized names are: `sh`, `bash`, `zsh`, `dash`,
`fish`, `ksh`, `csh`, `tcsh`, `python`, `python2`, `python3`, `perl`, `ruby`,
`node`, `nodejs`, `deno`, `bun`, `php`, `lua`, `awk`, `gawk`, `mawk`, `curl`,
`wget`, `nc`, `ncat`, `socat`, `env`, `xargs`, `osascript`, `tclsh`, `expect`,
`pwsh`, `rscript`, `busybox`.

### Policy

```toml
[[policy]]
cmd = "git status *"
effect = "allow"
read_only = true

[[policy]]
cmd = "crm notes add *"
effect = "ask"
rate_limit = "20/hour"

[[policy]]
cmd = "git push *"
effect = "deny"
```

| Key | Required | Default | Rules |
| --- | --- | --- | --- |
| `cmd` | yes | — | Whitespace-separated tokens; first token matches the tool name, the rest match `argv` |
| `effect` | yes | — | `allow`, `ask`, or `deny` |
| `read_only` | no | `false` | Allows execution in `observe` and `draft` when effect is `allow` |
| `always_ask` | no | `false` | Forces `ask` in execution modes and `deny` in `observe`/`paused` |
| `rate_limit` | no | absent | `<N>/<second|minute|hour|day|Ns|Nm|Nh|Nd>` with `N >= 1` |

Matching is token-by-token with `globset`; arguments are never joined. A rule
whose trimmed text is exactly `*` matches everything. A trailing `*` token
matches zero or more remaining arguments; without it the argument count must be
exact. The first matching rule wins. If no rule matches, the tool call is
denied.

The mode matrix is:

| Mode | `allow` | `ask` | `deny` | `read_only` |
| --- | --- | --- | --- | --- |
| `paused` | deny | deny | deny | deny |
| `observe` | allow only if `read_only` | deny | deny | relevant |
| `draft` | allow only if `read_only` | ask | deny | relevant |
| `supervised` | allow | ask | deny | no effect |
| `autonomous` | allow | allow unless `always_ask` | deny | no effect |

For rules with `rate_limit`, Kairo reserves a call atomically inside a SQLite
`BEGIN IMMEDIATE` transaction, scoped to `(agent_id, tool_name, rule_cmd)` over
a sliding window. When the quota is exhausted, the call becomes an approval with
decision `rate_limited`. A failed execution or a denied call releases the
reservation by rewriting that audit row, so it does not consume quota.

### Hooks

```toml
[hooks]
on_approval_needed = "https://ops.example.com/kairo/approval-needed"
on_escalation = "https://ops.example.com/kairo/escalation"
on_budget_exceeded = "https://ops.example.com/kairo/budget-exceeded"
on_run_failed = "https://ops.example.com/kairo/run-failed"
on_digest_ready = "cat > /var/log/kairo/digest.json"
```

All keys are optional. When the target starts with `http://` or `https://`,
Kairo sends a JSON `POST` with the envelope
`{"event":"<hook>","timestamp_ms":<ms>,"payload":{...}}`. Any other target is
executed with `/bin/sh -c` and receives the same envelope on stdin. Hook
execution is best-effort, has a 15-second timeout, and failures only emit a
warning. Target configuration always comes from the operator's `agent.toml`,
never from the agent.

## Hygiene

Hygiene runs on `daemon.hygiene_cron` (when configured) or on demand with
`kairo hygiene run`.

- Runner resolution: `daemon.hygiene_runner`, otherwise `agent.triage.runner`.
  It must be an `openai_compat` runner; otherwise the cycle is skipped.
- Window: memories updated in the last 24 hours, up to 100 items.
- Output: `archive_ids` and up to 20 `merged` items. A response with more than
  20 merged items invalidates the whole consolidation batch; nothing from that
  batch is archived. Merged content is limited to 4096 characters and 0.85
  confidence.
- A merged global memory (`entity_id = null`) is accepted only when every
  archived memory in the batch is global. Mixed batches cannot leak entity
  memories into global scope.
- Timeout: `min(budget.timeout_secs, 30)`, at most 4096 output tokens.
- The daily budget is checked before the LLM call.
- Success records a `hygiene` run and fires `on_digest_ready` with counts,
  cost, and summary.

## Validation behavior

- `config.toml` and `runners.toml` are validated when the daemon starts;
  `agent.toml` files are validated when loaded.
- Unknown enum values, missing required keys, invalid IDs, invalid policy
  globs, invalid rate limits, invalid cron expressions, unsafe tool names, and
  unsafe interpreter/secrets combinations are configuration errors.
- Session errors: an unknown `delivery`, `delivery = "wake"` without a
  non-empty `wake_cmd`, `delivery = "cli"` without `[runner]`, or
  `lease_secs` outside `10..=86400`.
- Schedule errors: an invalid or duplicate `id`, an invalid cron expression, an
  empty `event_type`, or a `payload_json` that is not valid JSON or exceeds
  16 KiB.
- `load_all_agents` reads directories in sorted order and ignores directories
  without `agent.toml`.
