# Deployment guide

This guide covers a production daemon on Linux (systemd) and macOS (launchd).
The daemon is a single foreground process; the init system supervises it.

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

### 3. Configure secrets

Runner CLI credentials (`env_passthrough`, for example `ANTHROPIC_API_KEY`) are
read from the daemon environment. Put them in `/etc/kairo/kairo.env`:

```bash
sudo install -m 0600 -o kairo -g kairo /dev/null /etc/kairo/kairo.env
sudoedit /etc/kairo/kairo.env
```

```dotenv
ANTHROPIC_API_KEY=replace-me
```

Keep the file `0600`. It is loaded by
`EnvironmentFile=-/etc/kairo/kairo.env`; the leading `-` makes the file optional.

The vault passphrase should come from `/etc/kairo/vault.key`, outside
`KAIRO_HOME`:

```bash
sudo install -m 0600 -o kairo -g kairo /dev/null /etc/kairo/vault.key
sudo sh -c 'printf "%s\n" "your-strong-passphrase" > /etc/kairo/vault.key'
```

`KAIRO_VAULT_KEY_FILE=/etc/kairo/vault.key` is already set in the unit. The file
must be a regular file owned by the service user and inaccessible to group and
others.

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
- `NoNewPrivileges=true`;
- `PrivateTmp=true`;
- `ProtectSystem=strict` and `ProtectHome=true`;
- `ReadWritePaths=/var/lib/kairo`;
- `UMask=0077`.

The daemon must read the vault key from `/etc/kairo`; this is allowed under
`ProtectSystem=strict` because the path is read-only, not hidden.

### 5. Logs

Kairo writes logs to stderr. Under systemd they go to the journal:

```bash
journalctl -u kairo -f
journalctl -u kairo --since "1 hour ago"
```

Set `log_format = "json"` in `/var/lib/kairo/config.toml` for structured
one-object-per-line logs. Restart the service after changing configuration.

### 6. Landlock

Filesystem confinement requires Linux 5.13+ with Landlock enabled and applies to
headless `cli` runs. Kairo uses ABI V3 in best-effort mode: on unsupported
kernels it logs nothing special and continues without filesystem confinement. Do
not rely on Landlock on such kernels. Process-group isolation and the admin gate
still apply.

### 7. Session-First operation

`pull` and `wake` agents need no runner and no extra service. The daemon serves
`kairo next`, `kairo wait`, and `kairo exec` over the Unix socket, and the live
session runs the same `kairo` binary:

```bash
export KAIRO_HOME=/var/lib/kairo
kairo next --agent example
```

- Session tokens live in `/var/lib/kairo/sessions` (directory `0700`, files
  `0600`). The directory is already covered by `StateDirectory=kairo` and
  `ReadWritePaths=/var/lib/kairo`.
- The socket and token files are `0600`, so run the session as the `kairo`
  service user. A session under another account cannot connect without
  deliberately widening permissions, which weakens the token boundary.

For `delivery = "wake"`, `wake_cmd` runs inside the daemon's systemd sandbox
(`ProtectHome=true`, `PrivateTmp=true`, service user). It must be able to reach
the channel that hosts the session:

- **tmux:** the daemon and the session must share a tmux server. With
  `PrivateTmp=true` the default socket under `/tmp` is private to the service;
  point both sides at a shared `TMUX_TMPDIR` outside `/tmp`.
- **Maestri or another agent bridge:** the command must exist on the daemon
  `PATH` and authenticate as the service user. Extend `PATH` in the unit when
  the CLI lives outside `/usr/local/bin` and `/usr/bin`.

`wake_cmd` is operator configuration executed with `/bin/sh -c`; treat it like a
hook. Only `{{agent_id}}` is substituted, and event data arrives through the
environment and stdin, never through shell interpolation.

Keep the vault passphrase out of the session environment. `kairo exec` lets the
daemon decrypt and inject secrets, so do not export `KAIRO_VAULT_PASSPHRASE` or
`KAIRO_VAULT_KEY_FILE` in the session. For a hard boundary, run the daemon as a
dedicated user and keep `/var/lib/kairo` unreadable to the session account.

## macOS with launchd

The template uses per-user paths and a Homebrew-aware `PATH`.

### 1. Install the binary

```bash
cargo install --path crates/kairo-cli
# or copy a release binary and adjust ProgramArguments in the plist
```

### 2. Prepare directories

```bash
mkdir -p "$HOME/Library/Application Support/kairo"
mkdir -p "$HOME/Library/Logs"
mkdir -p "$HOME/.config/kairo"
chmod 700 "$HOME/.config/kairo"
```

`KAIRO_HOME` in the plist is
`/Users/YOUR_USER/Library/Application Support/kairo`. Replace `YOUR_USER` with
the real account name before loading.

The vault key path in the template is
`/Users/YOUR_USER/.config/kairo/vault.key`; create the parent directory with
mode `0700` and the key file with mode `0600`. Keeping the key outside
`KAIRO_HOME` separates it from `vault.enc`. For stronger separation, use a
dedicated user.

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

The plist includes `PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin` so
`resolve_command_path` can find runners such as `claude` or `opencode`.

macOS has no Landlock. A `cli` run uses the same UID as the daemon and can read
files that UID can read. Use a dedicated account and keep `KAIRO_HOME`, the
vault, and the key outside the runner's reachable tree.

### Session-First on macOS

The launchd daemon runs as the logged-in user, so Claude Code, OpenCode, Codex,
Antigravity, and terminal sessions can use the socket and
`~/Library/Application Support/kairo/sessions` directly:

```bash
export KAIRO_HOME="$HOME/Library/Application Support/kairo"
kairo next --agent example
```

In `pull` and `wake`, the session has the filesystem reach of your user account;
Kairo does not confine it. Keep the vault passphrase out of your shell profile
if the session should not be able to open the vault and its key file.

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

`sessions/` holds ephemeral session tokens. It does not need to be backed up,
and restoring old token files is not useful.

### Vault

Back up `vault.enc` together with the passphrase/key file, stored separately
from the ciphertext. The vault uses atomic rename, but a backup of the whole
Kairo home is still most consistent with the daemon stopped.

### Restore

1. Stop the service.
2. Restore `kairo.db` (and WAL/SHM when using a file copy), `vault.enc`, and the
   key file.
3. Restore ownership and permissions (`kairo:kairo` on Linux, `0600` files,
   `0700` directories).
4. Start the service and verify `kairo runs tail` and `kairo cost report`.

## Upgrades

Install the new binary over the old path, restart the service, and verify the
logs. Database migrations are idempotent and run when the daemon opens the
database. Back up the database and vault before upgrading.

## Health checks

- `kairo daemon start --once` processes eligible events and exits.
- `kairo wait --agent <id> --timeout 1s` proves the daemon is reachable from a
  session: it returns `NO_EVENTS` when the queue is idle, and claims an event if
  one is ready.
- `kairo runs tail --limit 20` shows recent executions, including session runs.
- `kairo cost report --days 1` shows daily usage.
- `kairo approvals list --status pending` shows work waiting for a human.
