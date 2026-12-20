# HSYNC Client — Documentation

HSYNC is a file-synchronization client. It keeps a local directory in sync in
real-time either with a central **HSYNC server** (Server Mode) or directly with
other devices (peer-to-peer **p2p Mode**) — on the same local network via mDNS,
or across networks through an optional rendezvous. The prebuilt binaries and
packages are self-contained: no Python runtime is required (only the PyPI
package and a source build need Python).

## Start here

This guide is organised as a linear journey; pick the step that matches where
you are.

### 1. Install

Pick a method in the [Getting Started](getting-started.md) chooser (installer
script, standalone binary, Windows installer, `.deb`, `.rpm`, WD My Cloud OS5,
the PyPI package, or from source); the asset names and checksums are in [Installation](installation.md).

- [`.deb` package guide](debian-package.md) — systemd service, custom paths, ACLs.
- [PyPI package guide](getting-started-pypi.md) — `pipx`/`uv` on a Python 3.12–3.14 host.
- [Migration Guide](migration.md) — coming from rsync, Syncthing, or manual copies.

### 2. Choose a mode and run your first sync

HSYNC runs in two mutually exclusive modes. The [Getting Started](getting-started.md)
chooser picks the right path; each path is a complete, copy-paste walkthrough:

| Mode | Walkthrough | Best for |
|------|-------------|----------|
| **Server Mode** (central server) | [Getting Started — Server Mode](getting-started-server.md) | remote / internet sync, multiple sites |
| **p2p Mode** (peer-to-peer) | [Getting Started — p2p Mode](getting-started-p2p.md) | devices on the same network (mDNS) or across networks via a rendezvous; no server |

For the concepts behind each mode (how they work, security, master election),
see [Server Mode](server-mode.md) and [p2p Mode](p2p-mode.md).

### 3. Configure

- [Configuration](configuration.md) — shared options: sync, compression, delta, logging, auto-tuning.
- [Configuration — Server Mode](configuration-server.md) — server URL, API key, SSL/TLS, env vars.
- [Configuration — p2p Mode](configuration-p2p.md) — rendezvous, master election, `HSYNC_P2P_PASSPHRASE`/`HSYNC_P2P_KEY`, stability.

### 4. p2p: same network or across networks

Devices on the same local network find each other through mDNS, which is
**always on**; a discovery server only adds discovery across networks.

| Task | Guide |
|------|-------|
| Sync devices on the **same network** (mDNS only) | [Sync on the local network](p2p-lan.md) |
| Sync across networks through a **discovery server** (mDNS stays on) | [Sync across networks](p2p-rendezvous.md) |

### 5. Operate

| Task | Guide |
|------|-------|
| Practical recipes (backup, mirror, multi-device, bandwidth) | [Examples](examples.md) → `examples-server.md` / `examples-p2p.md` |
| Schedule one-shot syncs (cron, systemd, launchd, Task Scheduler, alerts) | [Scheduling](scheduling.md) |
| Read the client logs | [Log Labels](log-labels.md) |
| Restore a deleted file | [Trash](trash.md) |
| Troubleshooting | [Troubleshooting](troubleshooting.md) — [FAQ](faq.md) (common + `faq-server.md` / `faq-p2p.md`) |

### 6. Understand

- [Sync Modes](sync-modes.md) — server vs p2p topologies, directions and deletions.
- [Authentication](authentication.md) — API key, p2p shared secret, trust and pinning.
- [Platform limits](platform-limitations.md) — what Linux, Windows and macOS each guarantee (permissions, symlinks, long paths, case-insensitive names).

### 7. Reference

- [Usage](usage.md) — CLI syntax and behaviour (symlinks, error handling, auto-tuning).
- Run `hsync server --help` or `hsync p2p --help` for the complete option list.

## For contributors

How the client works inside, measured performance and the test suites:

- [Internal architecture](internal/architecture.md), [Sync Flow](internal/sync-flow.md), [Conflict Resolution](internal/conflict-resolution.md)
- [p2p protocol internals](internal/p2p-internals.md), [Auto-tuning internals](internal/autotune.md)
- [Performance](internal/performance.md), [Developer Guide](internal/developer.md), [Test Suite Guide](internal/testing.md), [Stress Test Plan](internal/stress-test-plan.md)
- [Relay Rendezvous Plan](internal/relay-rendezvous-plan.md) — feasibility study, not implemented.

## Associated Ecosystem Components

> The other HSYNC ecosystem components are listed in the
> [project README](../README.md#part-of-the-hsync-ecosystem).
