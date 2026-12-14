# Deployment guide

This guide covers a production daemon on Linux (systemd) and macOS (launchd).
The daemon is a single process. Run it in the foreground under an init system,
or use `kairo daemon start --background` for a local workstation.

## Local daemon

For a single-user workstation, install the binary plus skill and run the daemon
in the background:

```bash
kairo install
kairo daemon start --background
kairo daemon status
```

`kairo install` writes the skill to Claude Code, Codex, Antigravity, OpenCode, and
`~/.agents/skills`, and initializes `~/.kairo` idempotently. Use
`kairo daemon stop` for a graceful shutdown. Use systemd or launchd for an
always-on production service.

## Linux with systemd

### 1. Create the service user and directories

```bash
sudo useradd --system --home /var/lib/kairo --shell /usr/sbin/nologin kairo
sudo install -d -o kairo -g kairo -m 0700 /var/lib/kairo
sudo install -d -o kairo -g kairo -m 0700 /etc/kairo
```

`StateDirectory=kairo` in the unit also creates `/var/lib/kairo` with the
correct ownership if it does not exist.

### 2. Install the binary

```bash
sudo install -m 0755 target/release/kairo /usr/local/bin/kairo
```

The unit in this repository uses `/usr/local/bin/kairo daemon start`.

### 3. Configure the environment

Model access for Kairo's optional triage and memory hygiene is read from the
daemon environment. Put only the variables the daemon needs in
`/etc/kairo/kairo.env`:

```bash
sudo install -m 0600 -o kairo -g kairo /dev/null /etc/kairo/kairo.env
sudoedit /etc/kairo/kairo.env
```

```dotenv
OPENAI_API_KEY=replace-me
```

`[llm].api_key_env` in `/var/lib/kairo/config.toml` must name this variable
(for example `OPENAI_API_KEY`) and must not start with `KAIRO_`.

Keep the file `0600`. It is loaded by
`EnvironmentFile=-/etc/kairo/kairo.env`; the leading `-` makes the file optional.

### 4. Install and start the unit

```bash
sudo cp deploy/kairo.service /etc/systemd/system/kairo.service
sudo systemctl daemon-reload
sudo systemctl enable --now kairo
sudo systemctl status kairo
```

The unit applies:

- `User=kairo` / `Group=kairo`;
- `StateDirectory=kairo`;
- `NoNewPrivileges=yes`;
- `PrivateTmp=yes`;
- `ProtectSystem=strict` and `ProtectHome=true`;
- `ReadWritePaths=/var/lib/kairo`;
- `UMask=0077`.

### 5. Logs

Kairo writes logs to stderr. Under systemd they go to the journal:

```bash
journalctl -u kairo -f
journalctl -u kairo --since "1 hour ago"
```

Set `log_format = "json"` in `/var/lib/kairo/config.toml` for structured
one-object-per-line logs. Restart the service after changing configuration.

### 6. Session-First operation

`pull` and `wake` agents need no extra service. The daemon serves `kairo next`,
`kairo wait`, watchers, threads, and the memory/schedule calls over the Unix
socket, and the live session runs the same `kairo` binary:

```bash
export KAIRO_HOME=/var/lib/kairo
kairo attach example
kairo next --agent example
```

`kairo attach` ties the agent to the host session PID, detects OpenCode or tmux
for push wake, and returns the Partner Context Brief plus role, threads,
memories, watchers, schedules, and pending events. The daemon renews the 1800
second session lease automatically while that PID lives. When the process exits,
the daemon removes the attachment; an agent with `require_attach = true` becomes
`offline`, stops receiving wakes, and its schedules and watchers advance without
enqueueing stale events. External events remain queued until the next attach.
`kairo agent create`, `kairo agent delete`, `kairo watch add`, `kairo watch
remove`, and `kairo agent role` hot-reload the daemon without a restart.

- Session tokens live in `/var/lib/kairo/sessions` (directory `0700`, files
  `0600`). The directory is already covered by `StateDirectory=kairo` and
  `ReadWritePaths=/var/lib/kairo`.
- The socket and token files are `0600`, so run the session as the `kairo`
  service user. A session under another account cannot connect without
  deliberately widening permissions.

For automatic push wake, `kairo attach` uses the built-in `kairo wake-driver`,
which executes direct argv without a shell. If detection is not possible, the
attachment reports `wake=pull` and the session uses `kairo wait`; a custom
`--wake-cmd` overrides the channel for that attachment.

A custom `session.wake_cmd`, hook shell target, `triage.prefilter_cmd`, or
watcher command runs inside the daemon's systemd isolation
(`ProtectHome=true`, `PrivateTmp=true`, service user). It must be able to reach the
channel or service it needs:

- **tmux:** the daemon and the session must share a tmux server. With
  `PrivateTmp=yes` the default socket under `/tmp` is private to the service;
  point both sides at a shared `TMUX_TMPDIR` outside `/tmp`.
- **Maestri or another agent bridge:** the command must exist on the daemon
  `PATH` and authenticate as the service user. Extend `PATH` in the unit when
  the CLI lives outside `/usr/local/bin` and `/usr/bin`.

These operator commands run with a cleared environment and their own process
group. Only `{{agent_id}}` is substituted for `wake_cmd`, and event data arrives
through the environment and stdin, never through shell interpolation. Watcher
stdout is capped at 16 KiB. Because watcher commands run with a cleared
environment, they should use their own configuration or credential files rather
than relying on secrets in the daemon environment.

Kairo does not sandbox the harness. The live session keeps the filesystem and
network access of its own OS user. Use a dedicated account for the daemon and a
separate account or host for sessions when you need a hard boundary.

## macOS with launchd

The template uses per-user paths and a Homebrew-aware `PATH`.

### 1. Install the binary

```bash
cargo install --path crates/kairo-cli
# or copy a release binary and adjust ProgramArguments in the plist
```

Run `kairo install` as the same user that will open harness sessions. It writes
the `kairo` skill to Claude Code, Codex, Antigravity, OpenCode, and
`~/.agents/skills`, and initializes `~/.kairo`.

### 2. Prepare directories

```bash
mkdir -p "$HOME/Library/Application Support/kairo"
mkdir -p "$HOME/Library/Logs"
```

`KAIRO_HOME` in the plist is
`/Users/YOUR_USER/Library/Application Support/kairo`. Replace `YOUR_USER` with
the real account name before loading.

### 3. Install the LaunchAgent

```bash
cp deploy/com.kairo.daemon.plist "$HOME/Library/LaunchAgents/"
launchctl bootstrap gui/$(id -u) "$HOME/Library/LaunchAgents/com.kairo.daemon.plist"
launchctl kickstart -k gui/$(id -u)/com.kairo.daemon
```

Check status and logs:

```bash
launchctl print gui/$(id -u)/com.kairo.daemon
tail -f "$HOME/Library/Logs/kairo.log"
```

Unload with:

```bash
launchctl bootout gui/$(id -u)/com.kairo.daemon
```

The plist includes `PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin` so the
daemon can find `tmux` and bridge CLIs used by `wake_cmd`.

macOS has no kernel-level confinement from Kairo. The session runs with your
user's permissions; Kairo only owns the queue, leases, budgets, and memories.
Keep the daemon and the session under the same account for socket access, or
widen access deliberately.

### Session-First on macOS

The launchd daemon runs as the logged-in user, so Claude Code, OpenCode, Codex,
Antigravity, and terminal sessions can use the socket and
`~/Library/Application Support/kairo/sessions` directly:

```bash
export KAIRO_HOME="$HOME/Library/Application Support/kairo"
kairo next --agent example
```

In `pull` and `wake`, the session has the filesystem reach of your user account.
Keep `KAIRO_HOME` readable only by that user.

## Backups

### SQLite

Kairo uses WAL mode. For an online consistent backup, use SQLite's backup API
through the `sqlite3` CLI:

```bash
sudo install -d -o kairo -g kairo -m 0700 /var/backups/kairo
sudo -u kairo sqlite3 /var/lib/kairo/kairo.db \
  ".backup '/var/backups/kairo/$(date +%F).db'"
```

Ensure the backup directory exists and is writable by the service user.

Alternatively, stop the daemon and copy `kairo.db`, `kairo.db-wal`, and
`kairo.db-shm` together. Copying only `kairo.db` while the daemon is running can
lose recent WAL transactions.

`sessions/` holds ephemeral session tokens. It does not need to be backed up.
The database also stores schedules, watchers, threads, and attachments, so a
restore brings the partner's full working state back.

### Restore

1. Stop the service.
2. Restore `kairo.db` (and WAL/SHM when using a file copy).
3. Restore ownership and permissions (`kairo:kairo` on Linux, `0600` files,
   `0700` directories).
4. Start the service and verify `kairo runs tail` and `kairo cost report`.

## Upgrades

Use `kairo upgrade` to install a newer release:

```bash
kairo upgrade --check
kairo upgrade
kairo upgrade --version v0.2.0
```

`kairo upgrade` downloads the matching asset from the Kairo GitHub Releases,
verifies its SHA-256 checksum against `checksums.txt`, replaces the binary, and
refreshes the installed skills after a real upgrade. On a systemd or launchd
host, restart the service after upgrading:

```bash
sudo systemctl restart kairo
# or
launchctl kickstart -k gui/$(id -u)/com.kairo.daemon
```

You can also download a release tarball directly from
https://github.com/PierreOliveira1/kairo/releases or run the installer:

```bash
curl -fsSL https://raw.githubusercontent.com/PierreOliveira1/kairo/main/install.sh | sh
```

Database migrations are idempotent and run when the daemon opens the database.
Back up the database before upgrading.

## Health checks

- `kairo daemon status` proves the daemon is reachable for the current home.
- `kairo daemon start --once` processes eligible events and exits.
- `kairo wait --agent <id> --timeout 1s` proves the daemon is reachable from a
  session: it returns `NO_EVENTS` when the queue is idle, and claims an event if
  one is ready.
- `kairo runs tail --limit 20` shows recent executions.
- `kairo cost report --days 1` shows daily usage.
- `kairo agent list` shows `online`, `offline`, `active`, and `paused` agents
  with pending work and the last run.
- `kairo watch list` shows ambient watchers and their next check.
- `kairo thread list --agent <id>` shows the partner's open working state.
