# Scheduling & Automation (cron / systemd / launchd / Task Scheduler)

A one-shot run does one full sync cycle and exits, so a scheduler can act on
the **exit code**. Below: the exit codes and ready-to-use cron, systemd,
launchd and Task Scheduler setups.

## One-shot mode at a glance

Pass `--once` to run a single cycle and exit. Schedulers must always pass it:
without it the client keeps running.

```bash
hsync server --server-url server.example.com -b docs --once
```

In **p2p Mode** `--once` runs one slave cycle. Set a finite
`--peer-rendezvous-timeout` (the default waits for a peer forever; a run still
alone at the timeout exits with code `5`) and the shared secret:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b docs -p ~/Sync --once --peer-rendezvous-timeout 30
```

Keep the master running and schedule only the slave side.

Flags that make a run non-interactive and safe for schedulers:

| Flag | Purpose |
| ---- | ------- |
| `--allow-deletions` | Accepts in advance the deletion-risk confirmation of a `--sync-direction download-only` run into a non-empty folder. |
| `--env-file FILE` | Load `HSYNC_*` secrets from a file instead of the crontab. |
| `--log-file FILE` | Mirror the log to a rotating file (stdout still receives it). |
| `-n` / `--dry-run` | Validate a new bucket before scheduling it for real. |

## Exit codes

Schedulers should rely on the exit code, not on log output.

| Code | Meaning | Operator action |
| ---- | ------- | ---------------- |
| `0` | Sync completed; no anomalies (also a successful dry-run). | None. |
| `1` | Fatal error: invalid configuration, unreachable server, authentication failure, directory lock held by another process, or an unexpected exception. | Inspect the log; fix configuration. |
| `2` | The cycle completed but **some transfers failed**. Those files are retried on the next run. | Re-run; alert if it persists. |
| `3` | The **mass-deletion guard** tripped: incoming or offline deletions are held, or the cycle was stopped because the folder lost every file. | Review them, then run once with `--no-mass-delete-guard` or restore the files. |
| `4` | **Causal conflicts** were resolved by preserving `*_conflicted_copy_*` files. | Review the preserved copies. |
| `5` | **p2p one-shot only**: no peer/master was found within the rendezvous timeout (a lone client exits instead of serving as master), or the master found did not become ready in time; nothing was synchronized. | Verify the master is reachable. |
| `6` | The sync folder is unavailable: its root is missing, or a folder that still tracks files lost its `.hsyncfolder` marker (an unmounted drive). Nothing was synchronized. | Reconnect the drive or share; if the folder was replaced on purpose, reset the sync state. |

When several apply, the priority is `6` > `2` > `3` > `4`.

```bash
hsync server --server-url server.example.com -b docs --once || echo "sync failed"
```

## Best practices for automation

1. **Keep secrets in an env file, not on the command line** (the API key
   would show in `ps` and the crontab). Use a mode-`0600` file and pass it
   with `--env-file`:

   ```bash
   install -m 600 -o hsyncuser /dev/null /etc/hsync/hsync.env
   cat > /etc/hsync/hsync.env <<'EOF'
   HSYNC_SERVER_URL="server.example.com"
   HSYNC_API_KEY="hs_ACCOUNT_ID_ACCOUNT_SECRET"
   EOF
   ```

2. **Answer confirmations in advance.** Without a terminal the client stops
   instead of asking. Keyless p2p needs `--allow-unauthenticated-p2p` (better:
   set a shared secret); `download-only` into a non-empty folder needs
   `--allow-deletions`.

3. **Avoid overlapping jobs.** A second `hsync` on the same folder exits with
   code `1` and changes nothing, also when the first one was started by the
   desktop app. Both must run as the same user with the same `HSYNC_STATE_DIR`
   (or share `HSYNC_LOCKS_DIR`). A systemd timer never overlaps; with cron pick
   an interval longer than the slowest cycle.

4. **Alert on the exit code.** cron mails anything printed to stderr; systemd
   offers `OnFailure=`.

## cron

Hourly sync, secrets in an env file, log to a dedicated file:

```cron
# /etc/cron.d/hsync — hourly one-shot sync
0 * * * * hsyncuser hsync server -b documents -p /data/documents --env-file /etc/hsync/hsync.env --once --log-file /var/log/hsync/documents.log
```

* Keep each cron entry on one line (no continuation), or call a script.
* `hsyncuser` must own the synced directory and read `/etc/hsync/hsync.env`.
* Create the log directory first: `install -d -o hsyncuser /var/log/hsync`.
* Warnings on stderr go to cron's mail; add `2>&1` to log them instead.
* Trial a new bucket first with a dry run:

  ```bash
  sudo -u hsyncuser hsync server -b newbucket -p /data/newbucket \
      --env-file /etc/hsync/hsync.env -n
  ```

### p2p one-shot via cron

A slave that syncs and exits (exit `5` = no peer found within the timeout):

```cron
# HSYNC_P2P_PASSPHRASE (or HSYNC_P2P_KEY) lives in /etc/hsync/hsync.env
0 2 * * * hsyncuser hsync p2p -b shared -p /data/shared --once --peer-rendezvous-timeout 30 --env-file /etc/hsync/hsync.env
```

## systemd timer

On systemd, a timer beats cron: journal logging, failure notifications and
catch-up of missed runs. Two units make a scheduled sync.

`/etc/systemd/system/hsync-documents.service`:

```ini
[Unit]
Description=HSYNC one-shot sync of documents
Wants=network-online.target
After=network-online.target

[Service]
Type=oneshot
User=hsyncuser
Group=hsyncuser
EnvironmentFile=/etc/hsync/hsync.env
ExecStart=/usr/local/bin/hsync server -b documents -p /data/documents --once
# Client state (identity, sync state, trash) must be writable
StateDirectory=hsync
Environment=HSYNC_STATE_DIR=/var/lib/hsync
# Hardening
ProtectSystem=strict
ProtectHome=read-only
ReadWritePaths=/data/documents
PrivateTmp=true
NoNewPrivileges=true
```

`/etc/systemd/system/hsync-documents.timer`:

```ini
[Unit]
Description=Hourly HSYNC sync of documents

[Timer]
OnCalendar=hourly
# Run missed jobs at boot
Persistent=true
Unit=hsync-documents.service

[Install]
WantedBy=timers.target
```

Enable it with:

```bash
systemctl daemon-reload
systemctl enable --now hsync-documents.timer
```

### Alerting on failures

Add `OnFailure=` to the service so a notification unit runs whenever the
one-shot exits non-zero:

```ini
[Unit]
Description=HSYNC one-shot sync of documents
Wants=network-online.target
After=network-online.target
OnFailure=hsync-alert@%n.service
```

and a generic `hsync-alert@.service` that runs your notifier (email, webhook,
…):

```ini
[Unit]
Description=HSYNC failure alert for %i

[Service]
Type=oneshot
ExecStart=/usr/local/bin/hsync-alert.sh %i
```

### Trigger a run manually

```bash
systemctl start hsync-documents.service   # one cycle now
systemctl status hsync-documents.service  # result and exit code
systemctl list-timers hsync-documents.timer
```

## macOS (launchd)

A per-user **LaunchAgent** runs the sync at login and then at a fixed
interval. `launchd` does not expand `~`, so the plist uses absolute paths and
points at a wrapper script.

Create the directories and a `0600` env file:

```bash
mkdir -p "$HOME/bin" "$HOME/Library/LaunchAgents" \
    "$HOME/.config/hsync"
install -m 600 /dev/null "$HOME/.config/hsync/hsync.env"
cat > "$HOME/.config/hsync/hsync.env" <<'EOF'
HSYNC_API_KEY="hs_ACCOUNT_ID_ACCOUNT_SECRET"
EOF
```

Wrapper `$HOME/bin/hsync-sync.sh`:

```bash
#!/bin/sh
exec "$HOME/.local/bin/hsync" server \
    --server-url server.example.com -b documents \
    -p "$HOME/Documents" --once \
    --env-file "$HOME/.config/hsync/hsync.env" \
    --log-file "$HOME/Library/Logs/hsync-documents.log"
```

Agent `$HOME/Library/LaunchAgents/net.example.hsync.documents.plist` (replace
`USERNAME` with your account name):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
    "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>net.example.hsync.documents</string>
    <key>ProgramArguments</key>
    <array>
        <string>/Users/USERNAME/bin/hsync-sync.sh</string>
    </array>
    <key>StartInterval</key>
    <integer>3600</integer>
    <key>RunAtLoad</key>
    <true/>
</dict>
</plist>
```

Load it and run one cycle immediately:

```bash
chmod +x "$HOME/bin/hsync-sync.sh"
launchctl bootstrap gui/"$(id -u)" \
    "$HOME/Library/LaunchAgents/net.example.hsync.documents.plist"
launchctl kickstart -k gui/"$(id -u)/net.example.hsync.documents"
```

`StartInterval` is in seconds; keep it longer than the slowest cycle.
Remove the agent with:

```bash
launchctl bootout gui/"$(id -u)" \
    "$HOME/Library/LaunchAgents/net.example.hsync.documents.plist"
```

## Windows (Task Scheduler)

A scheduled task runs `hsync.exe` (installed in
`%LOCALAPPDATA%\Programs\HSYNC`) as your user, through a `.cmd` wrapper, with
the secret in an env file only you can read.

Create `%USERPROFILE%\hsync.env` and restrict it to your account:

```powershell
$key = 'HSYNC_API_KEY="hs_ACCOUNT_ID_ACCOUNT_SECRET"'
Set-Content -Encoding ascii "$env:USERPROFILE\hsync.env" $key
icacls "$env:USERPROFILE\hsync.env" /inheritance:r
icacls "$env:USERPROFILE\hsync.env" /grant:r "$env:USERNAME:(R)"
```

Wrapper `%LOCALAPPDATA%\Programs\HSYNC\hsync-sync.cmd`:

```bat
@echo off
mkdir "%LOCALAPPDATA%\HSYNC\logs" 2>nul
"%LOCALAPPDATA%\Programs\HSYNC\hsync.exe" server ^
    --server-url server.example.com -b documents ^
    -p "%USERPROFILE%\Documents" --once ^
    --env-file "%USERPROFILE%\hsync.env" ^
    --log-file "%LOCALAPPDATA%\HSYNC\logs\documents.log"
```

Register an hourly task that runs as you:

```powershell
$wrapper = "$env:LOCALAPPDATA\Programs\HSYNC\hsync-sync.cmd"
schtasks /Create /SC HOURLY /TN "HSYNC-Documents" /TR $wrapper /F
```

Run it once and inspect the last result:

```powershell
schtasks /Run /TN "HSYNC-Documents"
schtasks /Query /TN "HSYNC-Documents" /V /FO LIST
```

`Last Result` is the client's exit code. By default the task runs only while
you are logged on; to change that, edit the task's properties. Remove it with:

```powershell
schtasks /Delete /TN "HSYNC-Documents" /F
```

If `%LOCALAPPDATA%` contains spaces, quote the `/TR` path. For p2p one-shot
runs use the flags from the cron example.

## See also

- [CLI Options](configuration.md) — full reference of every flag.
- [Sync Modes](sync-modes.md) — one-shot vs continuous watch.
- [p2p Mode](p2p-mode.md) — peer rendezvous and one-shot `--once` runs.
- [Server Mode](server-mode.md) — server-mode setup.
