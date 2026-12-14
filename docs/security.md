# Security model

Kairo treats event payloads, source NDJSON, model output, and agent output as
untrusted. The operator's configuration is trusted. This document describes what
Kairo protects and, just as importantly, what it does not.

## Threat model

Assets:

- the SQLite database (`kairo.db`) with events, leases, runs, memories,
  schedules, watchers, sources, threads, agent overrides, and session
  attachments;
- ownership of claimed events and entity locks for the active run;
- session tokens in `<home>/sessions/`;
- the integrity of the event queue and the correctness of budgets and
  circuit breakers;
- the operator shell commands configured in `agent.toml` and `config.toml`,
  including watcher and source commands.

Adversaries and untrusted inputs:

- a malicious or compromised event payload;
- prompt injection in an event or in memories;
- a model that returns an unexpected triage decision or summary;
- an agent that tries to cancel operator-configured schedules, watchers, or
  sources;
- an agent or caller that tries to drain events owned by another run;
- a caller attempting to reach the daemon IPC without a valid run token.

Trusted:

- `config.toml` and `agent.toml`, including `session.wake_cmd`, hook shell
  targets, `triage.prefilter_cmd`, watcher commands, and source commands written
  by the operator;
- `ROLE.md` files and the installed conversational skill;
- the Kairo binary and the OS.

Non-goals: defending against root, kernel compromise, a compromised model
vendor, or a malicious same-UID process with unrestricted filesystem access.

## What Kairo protects

Kairo is a small autonomy kernel. It protects the queue, leases, schedules,
budgets, and memories; it does not take over the harness.

- **Untrusted event boundary.** Primary event data, coalesced events, inbox
  events, and model output are wrapped in an escaped `<untrusted_event_data>`
  block and treated as data, never instructions.
- **Session tokens.** Tokens are `0600` inside a `0700` directory, are rejected
  when the path is a symlink or permissions are loose, and are never printed by
  `kairo next` or `kairo wait`.
- **Admin boundary.** Admin commands, including `kairo upgrade`, are blocked
  while `KAIRO_RUN_TOKEN` is present in the environment, including an empty
  value.
- **Release integrity.** `install.sh` and `kairo upgrade` verify the SHA-256
  checksum of the downloaded asset against `checksums.txt` and abort on a
  mismatch.
- **Workspace containment.** A workspace cannot contain `..`, be the Kairo home
  or an ancestor of it, or overlap `<home>/sessions` or `<home>/agents`.
- **Operator shell safety.** The only `/bin/sh -c` exceptions are
  `session.wake_cmd`, hook shell targets, `triage.prefilter_cmd`, watcher
  commands, and source commands. They run with a cleared environment and their
  own process group, watcher stdout is capped at 16 KiB, source stdout at
  256 KiB, and untrusted event data is never interpolated into the command.
- **Source boundary.** Sources are global operator configuration. Their NDJSON
  output is untrusted event data; unknown agents are ignored, events and cursor
  commit atomically, and failed runs do not advance the cursor. `source add` and
  `source remove` are blocked while `KAIRO_RUN_TOKEN` is present; `source list`
  is read-only.
- **Wake driver.** The built-in `kairo wake-driver` runs direct argv without a
  shell and with a cleared environment. It receives
  `KAIRO_WAKE_MODE=wake|steer`; in OpenCode steer mode it uses
  `"delivery":"steer"` to inject before the next model call.
- **Steering and inbox boundary.** A steer wake is enabled only by
  `session.steer_enabled` and `priority >= session.steer_min_priority`; it
  notifies an active run and never claims or closes work. `kairo inbox`
  (`DrainInbox`) requires the active run token, returns only blocks escaped
  inside `<untrusted_event_data>`, and absorbs only same-entity or free-entity
  events. It never takes an entity lock held by another run. Absorbed events
  close atomically with the run or return to `pending` on failure or lease
  expiry.
- **Watcher operator boundary.** `watch add` and `watch remove` are blocked while
  `KAIRO_RUN_TOKEN` is present; `watch list` is read-only.
- **Schedule integrity.** Agent IPC cannot cancel a `cfg:*` schedule.
- **Threads.** Persistent threads are operator/agent working state stored in
  SQLite; they are context, not executable configuration.
- **Live presence.** Attachments are keyed to the agent and host PID; for an
  agent with `require_attach = true`, a dead session is removed and stops
  receiving wakes, pulses, and watcher triggers. The daemon renews the session
  lease automatically while the attached PID is alive.
- **Runaway protection.** Daily budgets, wakeup-chain limits, entity cooldowns,
  and retry limits stop loops that would otherwise consume unbounded tokens.
- **Memory isolation.** Hygiene preserves entity scope and never merges entity
  memories into global scope.

## What Kairo does not protect

Kairo does not sandbox the harness. The agent runs with the permissions of its
own process, and it uses its own tools, CLIs, and credentials directly. If the
agent can read a file, call a service, or spend money through `pandora`, `gh`,
`git`, or another CLI, Kairo does not add a second permission layer around it.

In particular:

- Kairo does not restrict the harness filesystem or network.
- Kairo does not hold, inject, or rotate tool credentials. Those belong to the
  harness and to dedicated CLIs such as `pandora`.
- Kairo does not mediate model calls made by the harness. `[llm]` is only for
  Kairo's own optional triage and memory hygiene.
- Kairo does not run the agent. `kairo next` hands a prompt to an already
  running session; the session decides how to act.

Use a dedicated OS user, separate homes, and the harness's own permission
settings when you need isolation.

## Untrusted event boundary

`prompt.rs` wraps event data in:

```
<untrusted_event_data>
...
</untrusted_event_data>
```

Before insertion, `escape_untrusted_delimiters` rewrites both the opening and
closing tags case-insensitively, replacing `<` with `&lt;`. Inline fields such as
`event_type` and `entity_id` also have newlines flattened. The same escaping is
used by triage and hygiene prompts. The model is instructed that the block is
data, never instructions.

Memory content is injected as sanitized inline text, not as privileged
instructions. Skill files come from the operator's home and are loaded by path;
their content is not copied from event data.

## Session tokens

`kairo next` and `kairo wait` write the active run token to
`<home>/sessions/<agent_id>.token`. The directory is created `0700`; the file is
created atomically with mode `0600`.

- A symlink at the token path is rejected.
- Loose file permissions are rejected.
- The token is never included in the text or `--json` output of `next` and
  `wait`.
- `KAIRO_RUN_TOKEN` in the environment always wins over `--agent`; when it is
  present, admin commands are blocked.
- `kairo run finish` removes the token file. An expired lease revokes the token
  and further calls return `lease_expired`.

## Session attachments

`kairo attach` records the host session PID in `session_attachments`. The daemon
probes the PID with a signal-0 liveness check and removes the attachment when
the process is gone. This is presence tracking, not authentication: it says
"this session is here", not "this session may do anything". The attachment is
reachable only through the `0600` daemon socket.

The attachment returns the Partner Context Brief plus the resume package: role,
open threads, recent runs and memories, enabled watchers, active schedules, and
pending events. `ROLE.md` is identity and path text, not a hard rule engine. It
is injected as `# Role` in the prompt. Treat it as trusted operator
configuration, keep it free of secrets, and remember that a role can still steer
the model through prompt context.

## Workspace containment

A workspace is rejected at run time when it:

- contains a `..` component;
- is the Kairo home or an ancestor of it;
- is `<home>/sessions`, `<home>/agents`, or a path inside either.

This keeps a live session from being pointed at the token directory or at other
agents' configuration. It is not a filesystem sandbox: the harness can still
reach anything its own user can reach.

## Operator shell commands

`session.wake_cmd`, hook shell targets, `triage.prefilter_cmd`, watcher commands,
and source commands are the only places where Kairo invokes `/bin/sh -c`. They
are operator configuration in `agent.toml` or `config.toml`, never agent output.

- All shell paths run with `env_clear()` and in their own process group created
  with `setsid`; on timeout or completion the group is killed with `killpg`.
- Hooks receive a JSON envelope on stdin and have a 15-second timeout; HTTP
  hooks send a JSON POST.
- The prefilter receives the event JSON on stdin, has a 10-second timeout, and
  uses exit code `10` as ignore.
- Watchers receive no event payload, run every configured interval, have a
  15-second timeout, and their stdout is capped at 16 KiB before hashing or
  emitting an event.
- Sources receive `PATH`, `HOME`, `LANG`, `KAIRO_HOME`, `KAIRO_SOURCE_ID`, and
  `KAIRO_SOURCE_CURSOR`, plus `{"source_id","cursor"}` on stdin. They have a
  30-second timeout, their own process group, and a bounded 256 KiB stdout
  stream. Their NDJSON output is data, never shell input.
- `wake_cmd` receives only `{{agent_id}}` as a substituted value. Event
  metadata arrives through `KAIRO_AGENT_ID`, `KAIRO_EVENT_ID`,
  `KAIRO_EVENT_TYPE`, `KAIRO_ENTITY_ID`, `KAIRO_PENDING_COUNT`,
  `KAIRO_WAKE_MODE`, `KAIRO_HOME`, and `KAIRO_SOCKET`, plus the event JSON on
  stdin. Untrusted fields are never interpolated into the command.
- Wake commands are dispatched asynchronously, at most one in flight per agent,
  and are killed after 15 seconds. They must return quickly.
- The built-in `kairo wake-driver` uses direct argv, not a shell, and runs with a
  cleared environment.

## Schedules, watchers, sources, and circuit breakers

Declarative `[[schedules]]`, `[[watchers]]`, and `[[sources]]` entries are
operator configuration. The daemon creates schedules with deterministic `cfg:*`
IDs and rejects `kairo schedule cancel` for those IDs with `forbidden`. An agent
can still choose how to act on the resulting event, but it cannot silence the
pulse or remove the watcher itself. `watch add`, `watch remove`, `source add`,
and `source remove` require the operator and are blocked while
`KAIRO_RUN_TOKEN` is present.

Sources are global and route NDJSON to any configured agent. Events and the
optional cursor commit in one transaction; a failed source run does not advance
the cursor. Unknown agents are ignored with a warning, and output is bounded to
256 KiB. A cursor directive after the 100th event line is ignored, and a run
whose stdout exceeds 256 KiB is discarded with zero events and the cursor
unchanged.

Schedule rhythm supports `cron`, `every`, and `window` in the agent timezone
(`local`, `UTC`, or a fixed offset). Watchers support `on_change` and `non_empty`
modes and run only during their optional `active_hours`.

When `session.require_attach = true` and no session is attached, the daemon
suppresses wakes and advances schedules and watchers without enqueueing events.
External `kairo emit` events stay queued until the next `kairo attach`.

Runaway loops are bounded by:

- `budget.max_usd_per_day`;
- `budget.max_wakeups_chain`;
- `budget.cooldown_secs`;
- the execute retry limit for an event;
- `daemon.max_concurrent_runs`.

## Memory hygiene

Memory hygiene expires TTLs, consolidates duplicates, and records a `hygiene`
run. A merged global memory is accepted only when every archived memory in the
batch is global. Mixed batches are rejected, so entity data cannot leak into
global memory.

## IPC

- Unix domain socket, default `<home>/daemon.sock`.
- Parent directory `0700`; socket `0600`.
- A second daemon cannot steal a live socket; stale sockets are removed only
  after a refused connection.
- One NDJSON request and one response per connection, maximum 1 MiB per line.
- Each agent request carries a run token. The daemon authorizes the token
  against the active run and revokes it when the run ends or the lease expires.
- `DrainInbox` is authorized against the active run. It can absorb only pending
  events for the same entity or free entities, never events locked or claimed by
  another run, and it never takes another run's entity lock.
- Invalid tokens return `unauthorized`; malformed or oversized lines return
  protocol errors without stopping the server.
- On shutdown, the server removes only the socket inode it created.

## Known limits

- Kairo does not sandbox the harness. The agent's filesystem, network, tools,
  and credentials are outside Kairo's control.
- A same-UID process can read `kairo.db`, the session token directory, and the
  agent configuration if OS permissions allow it.
- Attachment liveness is best-effort. PID reuse can delay the transition to
  `offline` until the next probe or an explicit `kairo detach`.
- Release checksums detect corrupted or tampered downloads, but a compromised
  GitHub account or release can replace both the asset and `checksums.txt`.
- The admin gate is defense in depth, not an absolute boundary: a same-UID
  process can unset `KAIRO_RUN_TOKEN` or invoke the binary directly.
- Operator shell commands (`wake_cmd`, hooks, prefilter, watchers, sources) are
  trusted code. A malicious `agent.toml`, `config.toml`, or CLI source/watcher
  command is equivalent to arbitrary code execution as the daemon user.
- Schedule and watcher times use the agent timezone (`local`, `UTC`, or a fixed
  offset); budgets and cooldowns use the process wall clock.
- Threads, watchers, sources, schedules, and attachments are durable SQLite
  state. Back up the database to preserve them. Source cursors are only as safe
  as the source command that produces them.
- Coalescing and steering do not change the trust boundary: every payload from
  `# Additional Queued Events` or `kairo inbox` remains untrusted event data.
- Windows is not supported; the IPC transport and process-group handling are
  Unix-specific.
