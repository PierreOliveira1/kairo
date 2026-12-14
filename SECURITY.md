# Security policy

## Supported versions

Kairo is pre-1.0. Security fixes are provided for the latest `0.3.x` line on the
`main` branch. Older revisions and forks are not supported.

## Reporting a vulnerability

Do **not** open a public issue, discussion, or pull request for a vulnerability.

Use GitHub Security Advisories for this repository: open the repository's
**Security** tab, choose **Report a vulnerability**, and provide a private
advisory. Include:

- affected version or commit;
- operating system and kernel version;
- a minimal reproduction or proof of concept;
- impact and any known mitigations;
- whether the issue is already public.

There is no security email address. GitHub Security Advisories is the private
reporting channel.

The maintainers will acknowledge the report, investigate, and coordinate a fix
and disclosure in the advisory. Please do not disclose the issue publicly until
a fix or mitigation is available.

## Scope

Kairo is an autonomy kernel for live agent sessions, built from four crates:
`kairo-core`, `kairo-db`, `kairo-ipc`, and `kairo-cli`. It does not sandbox the
harness: Claude Code, OpenCode, Codex, Antigravity, or any other live session
keeps its own filesystem, network, and tool permissions. Kairo protects the
boundaries it owns.

In scope:

- the `kairo` daemon, CLI, database, IPC protocol, and session lifecycle;
- the `<untrusted_event_data>` prompt boundary and event/entity isolation;
- session claims, leases, automatic lease renewal, run completion, and session
  token files;
- workspace containment for agents;
- operator shell exceptions: `session.wake_cmd`, hook shell targets,
  `triage.prefilter_cmd`, watcher commands, and source commands;
- the built-in `kairo wake-driver`, which runs without a shell;
- triage, memory, budgets, schedules, watchers, sources, threads, and circuit
  breakers;
- the systemd and launchd templates when used as documented.

Out of scope:

- attacks requiring root or kernel compromise;
- a malicious same-UID process with unrestricted filesystem access, except
  where Kairo claims a specific boundary;
- the harness's own tools, MCP servers, plugins, or model behavior;
- denials of service caused by operator-configured hooks, prefilter commands,
  wake commands, watcher commands, source commands, or the harness;
- physical access, stolen unlocked sessions, or compromised build machines.

## Threat model summary

Kairo treats event payloads, model output, child process output, wake channels,
and stored memories as untrusted. The operator's TOML configuration is trusted.

Implemented defenses include:

- an escaped `<untrusted_event_data>` boundary that keeps event content as data;
- a `0600` Unix domain socket inside a `0700` home, with a live-socket probe and
  inode-bound cleanup;
- session tokens written to `<home>/sessions/<agent_id>.token` (directory
  `0700`, file `0600`, rejecting symlinks and loose permissions), removed by
  `kairo run finish` and revoked when the lease expires;
- `KAIRO_RUN_TOKEN` precedence over `--agent`, with `next`, `wait`, and admin
  commands blocked while the variable is set;
- workspace containment: an agent workspace cannot contain `..`, be the home, an
  ancestor of it, `<home>/sessions`, `<home>/agents`, or a path inside either;
- operator shell exceptions (`session.wake_cmd`, hook shell targets,
  `triage.prefilter_cmd`, watcher commands, and source commands) that run with
  `env_clear()`, their own process group (`setsid`/`killpg`), and a short
  timeout; watcher stdout is capped at 16 KiB, source stdout at 256 KiB, and
  untrusted event data is never interpolated into the command (only
  `{{agent_id}}`, validated by `^[A-Za-z0-9_-]{1,64}$`, plus metadata through
  environment variables and JSON on stdin);
- the built-in `kairo wake-driver`, which executes direct argv without a shell
  and with a cleared environment;
- watchers as operator configuration: `watch add` and `watch remove` are blocked
  while `KAIRO_RUN_TOKEN` is present, and `watch list` is read-only;
- sources as global operator configuration: source commands run with
  `env_clear()`, `PATH`/`HOME`/`LANG`/`KAIRO_HOME`/`KAIRO_SOURCE_ID`/
  `KAIRO_SOURCE_CURSOR`, `{"source_id","cursor"}` on stdin, a 30-second timeout,
  their own process group, and a 256 KiB stdout bound. A cursor directive after
  the 100th event is ignored so the cursor never skips discarded events, and
  stdout above 256 KiB is truncated, discarding the whole run with zero events
  emitted and the cursor preserved. Otherwise events and cursor commit atomically,
  unknown agents are ignored, and `source add`/`source remove` are blocked while
  `KAIRO_RUN_TOKEN` is present;
- automatic lease renewal for an attached session while its PID is alive, with a
  default session lease of 1800 seconds;
- `cfg:*` schedule protection: agent IPC cannot cancel them, and startup
  reconciliation only disables orphaned rows derived from `agent.toml`, never
  schedules created by agents or operators;
- triage circuit breakers that cap repeated failures, defer work, and keep the
  queue from spinning;
- daily budgets, wakeup depth limits, and per-entity cooldowns.

The full details are in [docs/security.md](docs/security.md).

## Known limits

### Harness containment

- Kairo does not confine the live harness. Its tools, MCP servers, scripts, and
  network access run with the permissions of the account that started it.
- A same-UID process can read or replace session tokens, read the database, or
  connect to the socket. File modes are not an OS boundary between processes of
  the same user.
- The admin gate is defense in depth. A same-UID process can unset
  `KAIRO_RUN_TOKEN` or call the daemon directly.

### Session tokens

- `kairo next` and `kairo wait` write
  `<home>/sessions/<agent_id>.token` with mode `0600` inside a `0700` directory.
  A compromised same-UID process can read the token while the run is active.
- `kairo run finish` removes the token; an expired lease revokes it and returns
  `lease_expired`.
- When `KAIRO_RUN_TOKEN` is present, it always wins over `--agent`, and `next`,
  `wait`, and admin commands are blocked. This keeps a session from switching
  identities through a flag; it does not stop a same-UID process from clearing
  the variable.

### Wake channels

- `session.wake_cmd` inherits the trust boundary of the channel it uses (`tmux`,
  Maestri, a terminal multiplexer, or a webhook). A channel that executes
  arbitrary input turns a wake into a shell entry point.
- The wake command is fired only when a triaged event is ready, the agent is not
  paused, no session run is active, and the cooldown has elapsed. It does not
  claim the event; the woken session calls `kairo next`.

### Schedules, watchers, sources, and budgets

- Schedules are evaluated in the agent's configured timezone: `local` by default,
  `UTC`, or a fixed offset. Budgets, cooldowns, and circuit breakers use the
  process wall clock.
- Only schedules and watchers derived from `agent.toml`, and sources derived from
  `config.toml`, are reconciled at startup. Schedules created with
  `kairo schedule add` remain until cancelled or fired.
- Watcher and source commands are trusted operator code. A malicious command in
  configuration or added through the CLI is equivalent to arbitrary code
  execution as the daemon user.
- Source cursors advance only with the events from a successful run. A cursor
  directive after the 100th event is ignored so the cursor never skips discarded
  events, and a run whose stdout exceeds 256 KiB is discarded as a failure with
  zero events emitted and the cursor preserved; a non-zero exit leaves the cursor
  unchanged.

### Wake driver

- The built-in `kairo wake-driver` does not use a shell; it executes a direct
  argv channel selected by `kairo attach`. A custom `--wake-cmd` is operator
  configuration and keeps the shell boundary described above.

### Platforms

- Linux and macOS are supported. Windows is not supported.
- Kairo provides no filesystem or network sandbox for the harness on either
  platform.

## Secure deployment checklist

- Run the daemon as a dedicated unprivileged user.
- Keep `KAIRO_HOME` at `0700`, outside the agent workspace, and back up the
  database.
- Run live sessions under an account that cannot read the daemon home when you
  need isolation from the harness.
- Keep LLM API keys in the harness environment or in a `0600` environment file;
  Kairo does not store model credentials.
- Review every `session.wake_cmd`, hook, `triage.prefilter_cmd`, watcher command,
  and source command before deployment; never derive them from event content.
- Keep the sessions directory private and remove stale tokens after abnormal
  session shutdowns.
