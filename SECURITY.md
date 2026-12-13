# Security policy

## Supported versions

Kairo is pre-1.0. Security fixes are provided for the latest `0.1.x` line on the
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

In scope:

- the `kairo` daemon, CLI, session claims, shim routing, and IPC protocol;
- the policy engine, approvals, tool execution, and rate limits;
- the vault, key handling, and secret injection;
- the sandbox: environment clearing, `PATH` shims, process groups, Landlock;
- prompt-boundary escaping and untrusted event handling;
- budget enforcement and event/entity isolation;
- the systemd and launchd templates when used as documented.

Out of scope:

- attacks requiring root or kernel compromise;
- a malicious same-UID process with unrestricted filesystem access, except
  where Kairo claims a specific boundary;
- vulnerabilities in third-party runners or models themselves;
- denials of service caused by operator-configured hooks, prefilter commands,
  wake commands, or runners;
- physical access, stolen unlocked sessions, or compromised build machines.

## Threat model summary

Kairo treats event payloads, model output, and child processes as untrusted. The
operator's TOML configuration is trusted.

Implemented defenses include:

- an escaped `<untrusted_event_data>` boundary;
- `env_clear()` and a restricted `PATH` containing only Kairo shims and system
  binaries;
- no shell for tools; `hooks` shell targets, `triage.prefilter_cmd`, and
  `session.wake_cmd` are the only operator-configured shell exceptions, each run
  with `env_clear()`. `session.wake_cmd` substitutes only `{{agent_id}}`
  (validated by `^[A-Za-z0-9_-]{1,64}$`) and passes event metadata through
  environment variables and JSON on stdin; no untrusted event payload is
  interpolated into these commands;
- Argon2id + ChaCha20-Poly1305 vault v2 with AAD, `0600`, `flock`, permission
  and ownership checks, and zeroization;
- fail-closed policy evaluation across five modes, atomic per-rule rate limits,
  and rejection of vault secrets in generic interpreters (including symlinks);
- SHA-256 approval hashes validated before and after the atomic claim;
- `setsid`/`killpg` process groups for every child, killed on timeout,
  cancellation, panic, and normal exit;
- Linux Landlock ABI V3, prepared in the parent before `fork`, with a narrow
  filesystem policy and graceful degradation on unsupported kernels;
- a Session-First runtime where a live session claims work with `kairo next` or
  `kairo wait` and runs guarded tools with `kairo exec`; the active token lives
  in `<home>/sessions/<agent_id>.token` (directory `0700`, file `0600`), is
  removed by `kairo run finish`, and is revoked when the lease expires; the
  sessions directory stays outside the Landlock policy of sandboxed `cli` runs;
- ephemeral IPC run tokens held only in memory, `0600` sockets, and 1 MiB line
  limits;
- `KAIRO_RUN_TOKEN` precedence over `--agent`, with `next`, `wait`, and admin
  commands blocked while the variable is set.

The full details are in [docs/security.md](docs/security.md).

## Known limits

### Linux

- Landlock requires a kernel with support enabled. On older kernels or kernels
  without Landlock, filesystem confinement silently degrades.
- The policy grants read access to `/etc` (needed by system libraries and
  tooling). Files there remain readable according to OS permissions, and the
  agent runs as the same service user; keep `/etc/kairo/kairo.env` at `0600` and
  do not place additional secrets in readable files.
- Landlock restricts filesystem access, not network access; IPC authorization
  still depends on run tokens.
- A child that calls `setsid` leaves the process group and cannot be reached by
  `killpg`.

### macOS

- There is no Landlock. The agent runs with the same UID as the daemon and can
  read any file that UID can read. Use a dedicated user and keep `KAIRO_HOME`,
  the vault, and the key file outside the runner's reachable tree.
- The admin command gate is defense in depth, not a same-UID boundary. A
  same-UID agent can unset `KAIRO_RUN_TOKEN`, connect to the socket with a forged
  token, or read the database and vault files directly.

### General

- The admin gate can be bypassed by a same-UID process that clears the
  environment; it is not an OS sandbox.
- Vault passphrases supplied through `KAIRO_VAULT_PASSPHRASE` are visible to
  same-UID processes that can inspect the daemon environment. Prefer
  `KAIRO_VAULT_KEY_FILE` with a private file in production.
- `hooks` shell targets, `triage.prefilter_cmd`, and `session.wake_cmd` execute
  operator-provided shell commands; they must never be derived from event
  content.
- A same-UID process can read `<home>/sessions/<agent_id>.token` despite `0600`;
  file permissions are not a boundary against the session's own user.
- Windows is not supported.

## Secure deployment checklist

- Run the daemon as a dedicated unprivileged user.
- Keep the vault key outside `KAIRO_HOME` (`0600`, owned by the service user).
- Keep runner credentials in `/etc/kairo/kairo.env` (`0600`) on Linux.
- Use kernel and container settings that expose Landlock on Linux.
- Keep `KAIRO_HOME` outside the agent workspace and outside the runner's home on
  macOS.
- Review every `tools`, `policy`, `hooks`, `triage.prefilter_cmd`, and
  `session.wake_cmd` entry before deployment.
- Back up the database and vault, and test restores.
