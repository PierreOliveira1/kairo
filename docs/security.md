# Security model

Kairo treats event payloads, model output, and the processes it launches as
untrusted. The operator's configuration is trusted. This document describes the
defenses implemented in code and the limits that remain.

## Threat model

Assets:

- the SQLite database (`kairo.db`) with events, memories, approvals, and audits;
- the encrypted vault (`vault.enc`) and its passphrase/key file;
- secrets injected into tools and HTTP runners;
- the host account and filesystem reachable by the daemon;
- budget and policy enforcement.

Adversaries and untrusted inputs:

- a malicious or compromised event payload;
- prompt injection in an event or in memories;
- a model that suggests unauthorized runners or commands;
- a tool/runner that spawns background processes or writes outside its scope;
- a caller attempting to reach the daemon IPC without a valid run token.

Trusted:

- `config.toml`, `runners.toml`, `agent.toml`, hooks, prefilter commands, and
  `session.wake_cmd` written by the operator;
- the Kairo binary and the OS.

Non-goals: defending against root, kernel compromise, a malicious same-UID
process with unrestricted filesystem access (notably on macOS), or a
compromised model vendor.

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
instructions. The skill catalog exposes operator-configured skill files on
demand; descriptions come from YAML frontmatter or the filename.

## Headless sandbox and environment

Headless `cli` runs receive a private directory tree:

- `<home>/tmp/runs/<run_id>/` (mode `0700`) with a `bin/` directory;
- `bin/` contains a symlink named `kairo` plus one symlink per declared tool,
  all pointing to the real Kairo binary;
- `PATH=<bin>:/usr/bin:/bin`;
- `HOME=<workspace>`;
- `TMPDIR=<run temp dir>`;
- `KAIRO_AGENT_ID`, `KAIRO_RUN_ID`, `KAIRO_RUN_TOKEN`, `KAIRO_SOCKET`.

The daemon calls `env_clear()` before exec, so no other daemon variable leaks.
Tools still receive only `PATH=/usr/bin:/bin`, `HOME=<workspace>`, optional
`LANG`, and the vault keys declared in `env_from_vault`. The shim decides the
tool name from `argv[0]`; the daemon checks that the tool is declared and that
the invocation passes policy.

Tool names are limited to 1–64 characters of `A-Z`, `a-z`, `0-9`, `.`, `_`, `-`,
cannot be `.`, `..`, or `kairo` (case-insensitive), and must be unique ignoring
case. This prevents path traversal and shadowing the CLI.

The `RunSandbox` directory is removed on drop. Tool output spillover lives under
`<workspace>/.kairo-output/` with directory mode `0700` and files `0600`.

## Session-First security

In `pull` and `wake` modes the worker is a live agent session, not a child of
the daemon. Kairo does not sandbox that session's own process; it confines what
the session can do through the daemon.

- **Session tokens.** `kairo next` and `kairo wait` write
  `<home>/sessions/<agent_id>.token` with mode `0600` inside a `0700`
  directory. The daemon authorizes every IPC request against the active run.
  `kairo run finish` removes the file; an expired lease revokes the token and
  returns `lease_expired`.
- **Token precedence.** An explicit `KAIRO_RUN_TOKEN` always wins over
  `--agent`, and its presence blocks `kairo next`, `kairo wait`, and admin
  commands. This keeps a session from switching identities through a flag.
- **Tool boundary.** `kairo exec` runs only tools declared in `agent.toml`,
  through the same policy engine, vault injection, rate limits, and SHA-256
  approvals as tool shims. The session cannot point `kairo exec` at an
  undeclared binary.
- **Config schedules.** `[[schedules]]` entries are operator configuration. The
  daemon owns their `cfg:*` IDs and rejects `kairo schedule cancel` for them
  with `forbidden`, so an agent cannot silence a proactive pulse through IPC. A
  pulse only enqueues an event; the agent still has to claim it and act within
  policy.
- **Vault.** Secrets are decrypted by the daemon at execution time and injected
  only into the tool process. A session never needs the vault passphrase. If
  the session runs as the same UID and can read `vault.enc` and the key file,
  that separation is lost; run the daemon under a dedicated user, or keep
  `KAIRO_VAULT_PASSPHRASE` and `KAIRO_VAULT_KEY_FILE` out of the session
  environment.
- **Filesystem.** In `pull` and `wake`, the session's filesystem reach is
  whatever its own environment grants. Landlock applies only to headless `cli`
  runs. Point `agent.workspace` at a dedicated directory and run the session
  under an account that cannot read `KAIRO_HOME`. A workspace may not be the
  Kairo home, an ancestor of it, `<home>/sessions`, `<home>/agents`, or a path
  inside either.
- **Sessions directory.** The sessions directory is outside the Landlock policy
  of sandboxed `cli` runs, so Landlock-confined tools cannot read a session
  token. A same-UID process on the host can still read it, as with any `0600`
  file.

## Vault

`kairo-vault` stores secrets in a version 2 JSON envelope:

- Argon2id key derivation with a random 16-byte salt;
- ChaCha20-Poly1305 with a random 12-byte nonce for every write;
- AAD binds `version`, `kdf`, Argon2 parameters, and the salt;
- ciphertext and metadata are base64 in the envelope;
- writes go to a private temp file (`0600`) followed by `rename`;
- the vault and its `<vault>.lock` file are protected by exclusive `flock`;
- vault and key-file reads require a regular file, owned by the current user,
  with no group/other permission bits;
- passphrase, derived key, plaintext, and secret entries are zeroized; the vault
  and entry map are cleared on drop.

Key names match `[A-Za-z_][A-Za-z0-9_]*` and are at most 128 characters.
`kairo vault set` reads the secret from stdin only.

The passphrase is read from `KAIRO_VAULT_PASSPHRASE` or from
`KAIRO_VAULT_KEY_FILE`. The key file must have private permissions. There is no
keyring integration.

## Policy engine

`evaluate_policy` is fail-closed:

1. The tool must be declared by the agent.
2. Vault secrets are rejected for generic interpreters unless the tool sets
   `allow_interpreter = true`. The configured path and its canonical symlink
   target are both checked.
3. A paused agent is denied.
4. The first policy rule that matches the tool name and the exact argument
   vector wins. Matching is per token with `globset`; arguments are never
   joined, so `["push", "origin main"]` cannot satisfy a rule written as
   `git push origin main`.
5. If no rule matches, or the matching rule is `deny`, the call is denied.
6. The mode matrix decides whether an allowed action executes or requires
   approval. `always_ask` always requires approval in execution modes.
7. A rule with `rate_limit` reserves quota atomically before execution. Quota is
   scoped to `(agent_id, tool_name, rule_cmd)` over a sliding window. Exhausted
   quota becomes an approval with decision `rate_limited`.

Allowed calls are audited in `tool_audit`. A reservation that does not result in
an execution is rewritten to `deny`, releasing quota. Approvals record their
own audit rows.

## Approvals

`kairo approvals approve` computes an immutable SHA-256 hash over length-prefixed
fields separated by NUL bytes:

```
<len(agent_id)>:<agent_id>\0<len(tool_name)>:<tool_name>\0<len(argv_json)>:<argv_json>
```

The hash is validated before the claim and again after the atomic
`pending → approved` transition. `argv_json` is re-parsed from the claimed row
and the tool must still be declared by the configured agent. After execution,
the approval becomes `executed` and an `approval_executed` event is enqueued
with the same entity as the original run. A second approval attempt fails
because it is no longer pending. Expired approvals transition to `expired` and
cannot be claimed.

## Process isolation

Every child that can outlive a single call is started in its own process group:

- runner CLI, vault-backed tools, shell hooks, and triage prefilter;
- `setsid()` runs in `pre_exec` (a single async-signal-safe syscall);
- on timeout, cancellation, panic, and normal leader exit, the daemon calls
  `killpg(pgid, SIGKILL)`;
- stdout/stderr are read in tasks so a background grandchild holding a pipe
  cannot block completion;
- timeout waits kill the group, reap the leader, and abort the readers.

Normal completion also kills the group. A deliberately daemonized tool that
should outlive the run is therefore not supported.

Limit: a grandchild that creates a new session (`setsid`) leaves the process
group and cannot be reached by `killpg`. This is inherent to process groups.

## Landlock (Linux)

On Linux, `prepare_landlock` builds the ruleset in the **parent**, before
`fork`, opening all paths and creating the rules. `pre_exec` calls only
`setsid`, `prctl(PR_SET_NO_NEW_PRIVS)`, and `landlock_restrict_self`; it does not
allocate, open paths, or touch Tokio. Errors are reported without allocating a
`Box`.

Policy (`ABI::V3`, `CompatLevel::BestEffort`):

- read-only: `/usr`, `/bin`, `/lib`, `/lib64`, `/etc`, `/dev/zero`,
  `/dev/urandom`, `/dev/random`, `<home>/skills`, every skill declared in
  `agent.toml`, and the runner/Kairo binary directories;
- read-write: the workspace, the run temp directory, and `/dev/null`;
- `/proc/self` is deliberately not included: opening it in the parent refers to
  the daemon, not the child;
- `/dev/null` is writable because `>/dev/null`, `2>/dev/null`, and runtimes that
  open it `O_RDWR` need write access;
- the home directory is never included wholesale;
- a workspace equal to the Kairo home, an ancestor of it, `<home>/sessions`,
  `<home>/agents`, or a path inside either is rejected at run time.

On kernels without Landlock, `CompatLevel::BestEffort` degrades to no
restriction. On non-Linux platforms the policy is a no-op. Landlock is not a
network sandbox and does not restrict Unix sockets, so IPC authorization still
depends on run tokens.

## Admin commands and the same-UID boundary

Admin commands, `kairo next`, and `kairo wait` are blocked when
`KAIRO_RUN_TOKEN` is present, including an empty value. This is **defense in
depth**, not an absolute boundary:

- a same-UID agent can unset the variable or invoke the binary directly;
- without Landlock (macOS or older Linux kernels), a same-UID agent can read
  `kairo.db`, `vault.enc`, and the key file if it knows the paths;
- the IPC socket is `0600`, but a same-UID process can connect and attempt
  forged tokens; the daemon only accepts tokens tied to an active run.

On macOS, run the daemon as a dedicated user and keep `KAIRO_HOME` and the vault
key outside the runner's reachable tree. Do not rely on the admin gate or on
Landlock there.

## IPC

- Unix domain socket, default `<home>/daemon.sock`.
- Parent directory `0700`; socket `0600`.
- A second daemon cannot steal a live socket; stale sockets are removed only
  after a refused connection.
- One NDJSON request and one response per connection, maximum 1 MiB per line.
- Each agent request carries a run token: an ephemeral `KAIRO_RUN_TOKEN` or a
  session token resolved from `<home>/sessions/<agent_id>.token`. The daemon
  revokes a token when the run ends, the worker is dropped, or the session lease
  expires.
- Invalid tokens return `unauthorized`; malformed or oversized lines return
  protocol errors without stopping the server.
- On shutdown, the server removes only the socket inode it created.

## Operator shell exceptions

`session.wake_cmd`, hook shell targets, and `triage.prefilter_cmd` are the only
places where Kairo executes `/bin/sh -c`. They are operator configuration in
`agent.toml`, never agent output, and each runs with `env_clear()`.

- Hooks receive a JSON envelope on stdin and have a 15-second timeout; HTTP
  hooks send a JSON POST.
- The prefilter receives the event JSON on stdin, has a 10-second timeout, and
  uses exit code `10` as ignore.
- `wake_cmd` runs with `env_clear()` and receives only `{{agent_id}}` as a
  substituted value. Event metadata arrives through `KAIRO_AGENT_ID`,
  `KAIRO_EVENT_ID`, `KAIRO_EVENT_TYPE`, `KAIRO_ENTITY_ID`,
  `KAIRO_PENDING_COUNT`, `KAIRO_HOME`, and `KAIRO_SOCKET`, plus the event JSON
  on stdin. Untrusted fields are never interpolated into the command. The
  daemon dispatches the command asynchronously with at most one wake in flight
  per agent; the child has its own process group and is killed after 15
  seconds, so `wake_cmd` must return quickly.

Failures are logged; helper processes run in their own process group.

## Known limits

- macOS has no filesystem confinement for `cli` runs; only process isolation,
  environment clearing, and the admin gate apply.
- In `pull` and `wake`, filesystem confinement is the live session's
  responsibility. Kairo's Landlock rules cover headless `cli` runs only.
- Session token files are `0600`; a same-UID process can read or replace them,
  like any other file owned by that user.
- Wake delivery inherits the trust boundary of the channel it uses (`tmux`,
  Maestri, terminal multiplexer); a channel that executes arbitrary input turns
  a wake into a shell entry point.
- A kernel without Landlock silently loses filesystem confinement on Linux.
- The Linux policy grants read access to `/etc`; secrets stored there remain
  readable according to OS permissions and the service UID.
- A `setsid` grandchild escapes `killpg`.
- Environment-based vault passphrases are visible to same-UID processes that can
  read the daemon environment; prefer a private key file in production.
- Budgets and rate limits use the local clock and process wall time.
- Windows is not supported; the IPC and sandbox paths are Unix-specific.
