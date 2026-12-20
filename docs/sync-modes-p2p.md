# Sync Modes — p2p Mode

> For Server Mode, see [Sync Modes — Server Mode](sync-modes-server.md).

In p2p Mode, devices talk directly, with no central server. One device is
elected **master** and serves files to the others (**slaves**). Peers find each
other through **mDNS** on the same local network (the default) or through an
optional **rendezvous** for groups spread across networks; election and data
transfer work the same way in both cases.

```bash
# The shared key authorizes writes; without it the group is read-only
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p ~/Sync
```

## How it works

1. Each peer announces itself via mDNS, or by registering with the configured
   rendezvous (see [Sync across networks](p2p-rendezvous.md)).
2. A deterministic **master election** picks one peer as master.
3. Slaves connect to the master; changes are broadcast in real time.

### Master election

The election is automatic and deterministic: a master that is already serving
keeps the role, `--prefer-master` wins over ordinary peers, and ties are broken
by device ID. See [p2p Mode → Master Election](p2p-mode.md#master-election).

## Sync Directions

The slave's direction controls what it sends to the master:

| Direction | CLI Flag | Description |
|---|---|---|
| **Bidirectional** (default) | `--sync-direction bidirectional` | Send changes to the master and receive from it. |
| **Upload-only** | `--sync-direction upload-only` | Send changes (deletions included, unless they are kept); ignore what other peers do. |
| **Download-only** | `--sync-direction download-only` | Only receive from the master, never upload. |

## Continuous mode

The default: peers keep watching the local folder and the master's changes with
no extra flag.

## Single sync (one-shot)

Pass `--once` to run a single sync cycle and exit, useful for cron jobs or a
manual "sync now":

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" hsync p2p -b mybucket -p ~/Sync --once
```

## Dry run

Preview what would change without modifying files. A dry run never writes, but
without a shared secret it still asks you to acknowledge the keyless run (or
pass `--allow-unauthenticated-p2p`):

```bash
hsync p2p -n -b mybucket -p ~/Sync
```

The plan lists one line per pending action and a closing summary; `-v` also
lists the files already in sync.

## Conflict handling

The master only relays: it does not favor any device. Conflicts are resolved
the same way as in Server Mode: when two peers change the same file at the same
time, the most recent change keeps the original name (if the edit times differ
by more than one second; otherwise one version is picked deterministically).
The other version is **never lost**: it is saved as
`_conflicted_copy_<timestamp>_<cid>`. Details: [Conflict
Resolution](internal/conflict-resolution.md).

## Further reading

- [p2p Mode Guide](p2p-mode.md) — detailed walkthrough
- [Configuration — p2p Mode](configuration-p2p.md) — all options
- [Authentication — Client-Side](authentication.md) — with and without a shared secret
- [p2p protocol spec](https://github.com/albertsdk/hsync-common/blob/main/docs/p2p-protocol.md) — authoritative election + security reference
