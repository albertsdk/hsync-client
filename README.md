<p align="center">
  <img src="docs/assets/hsync-client-social-preview.png" alt="HSYNC Client — The command-line sync engine. Real-time or scheduled. Peer-to-peer or through your own server. One binary. Linux, macOS, Windows, Raspberry Pi, WD NAS. Example commands: real-time p2p sync on the LAN, a dry run, and a nightly additive backup.">
</p>

<p align="center">
  <a href="docs/getting-started.md">Install</a> ·
  <a href="docs/getting-started-p2p.md">Try P2P with two terminals</a> ·
  <a href="docs/README.md">Documentation</a> ·
  <a href="https://github.com/albertsdk/hsync">HSYNC ecosystem</a>
</p>

<p align="center">
  <a href="https://github.com/albertsdk/hsync-client/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/albertsdk/hsync-client/ci.yml?branch=main&amp;label=CI&amp;logo=github" alt="CI build status"></a>
  <a href="https://codecov.io/gh/albertsdk/hsync-client"><img src="https://codecov.io/gh/albertsdk/hsync-client/graph/badge.svg?branch=main" alt="Test coverage"></a>
  <a href="https://github.com/albertsdk/hsync-client/releases/latest"><img src="https://img.shields.io/github/v/release/albertsdk/hsync-client?sort=semver&amp;label=release" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/albertsdk/hsync-client?label=license" alt="License: BSD-3-Clause"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/stack-Python_3-3776AB?logo=python&amp;logoColor=white" alt="Technology stack: Python 3"></a>
</p>

---

**`hsync` keeps a folder identical across your devices.** It runs continuously in
the background, or once per invocation from cron, a systemd timer, or CI.

> [!TIP]
> **Test with a throwaway folder first.** HSYNC propagates deletions and renames.
> Keep an independent, verified backup of anything important.

## See it work

Device B discovers Device A over mDNS and receives `hello.txt` in real time — no
server involved:

<p align="center">
  <img src="docs/assets/demo-p2p.gif" alt="P2P mode demo: a second peer discovers the first over mDNS and receives hello.txt in real time" width="720" />
</p>

## Install

The release publishes standalone binaries and system packages with a
`SHA256SUMS` file:

| Platform | Release assets |
| --- | --- |
| Linux | `hsync-client-linux-amd64.tar.gz`, `linux-arm64`; `.deb` (amd64, arm64, armhf); `.rpm` (x86_64, aarch64) |
| macOS | `hsync-client-darwin-amd64.tar.gz`, `darwin-arm64` |
| Windows | `hsync-client-windows-amd64-setup.exe`, `windows-amd64.zip` |
| WD My Cloud OS5 | Model-specific `.bin` package from [hsync-wd-os5](https://github.com/albertsdk/hsync-wd-os5) |

No Python runtime is required on the target. Choose the exact method and verify
the download in [Installation](docs/installation.md); the
[Getting Started chooser](docs/getting-started.md) links to one copy-paste page
per environment.

## Two ways to run

`hsync` runs in one of two mutually exclusive modes. Pick the one that fits each
sync group.

| | **Server Mode** | **p2p Mode** |
| --- | --- | --- |
| **Best for** | Devices across networks, a central copy, many clients | A few devices on the same network, or no infrastructure |
| **What you need** | Your own [HSYNC Server](https://github.com/albertsdk/hsync-server) | Nothing beyond the clients; mDNS finds peers |
| **Across networks** | HTTPS/WSS through your server | Optional self-hosted [Rendezvous](https://github.com/albertsdk/hsync-rendezvous) |
| **Guide** | [Server Mode](docs/getting-started-server.md) | [p2p Mode](docs/getting-started-p2p.md) |

Continuous mode is the default; `--once` runs a single cycle and exits. See
[Sync Modes](docs/sync-modes.md).

## Common jobs

- **Keep a folder in sync** between a laptop, a desktop, and a server, in both
  directions.
- **Back up a folder** one-way to a server or NAS, optionally without propagating
  deletions, so the destination never loses data because a source file was
  removed.
- **Publish a read-only mirror** that other devices download and never modify.
- **Share a drop folder** with a team: a file dropped on one machine lands on the
  others.

More scenarios, including NAS and photos, are in [Examples](docs/examples.md);
automation is covered in [Scheduling & Automation](docs/scheduling.md).

## What makes `hsync` different

| | Feature | What it means for you |
| --- | --- | --- |
| ⚡ | **Real-time, or once** | A filesystem watcher starts a transfer when a file is saved; `--once` runs a single cycle with a documented exit code for cron, systemd timers, and CI. |
| 🔍 | **Dry run and ignore rules** | `-n` prints the plan, one line per pending action, and writes nothing; `.hsyncignore` rules keep files out of the sync. |
| 🛡️ | **Mass-deletion guard** | A large batch of deletions, incoming or outgoing, waits for your confirmation. A folder that lost every file, such as an unmounted drive, stops the sync until you confirm. |
| ♻️ | **Local trash** | Files a sync deletes are kept on the device and can be restored with `hsync trash`. |
| ⚖️ | **Causal conflict handling** | Vector clocks decide what changed where. When two devices edit the same file, the losing version is kept as a conflict copy. |
| 🎬 | **Early transfer** | With `--early-transfer`, large new files such as recordings and exports are copied while they are still being written, and appear on other devices only when complete. Off by default; enable it on every device that should send or receive early. See [Early transfer](docs/configuration.md#early-transfer-of-large-files). |
| 🚀 | **Efficient transfers** | rsync-style block delta, zstd compression, resumable uploads, bounded concurrency, and bandwidth limits. |
| 🔐 | **Verified and authenticated** | SHA-256 on every transfer. HTTPS/WSS with API keys in Server Mode; a shared group key and pinned device certificates in p2p. |
| 🌐 | **Finds its peers** | mDNS discovery and automatic master election on the LAN; optional UPnP and a self-hosted Rendezvous with an encrypted relay across networks. |
| 📂 | **Plain files, no account** | No vendor account, no telemetry. The destination is an ordinary folder you can browse and back up with your own tools. |

## Documentation

| Guide | What it covers |
| --- | --- |
| [Documentation index](docs/README.md) | The complete map of the client guides |
| [Getting started](docs/getting-started.md) | Choose an install method and a mode |
| [Installation](docs/installation.md) | Release assets, checksums, and platform notes |
| [Server Mode](docs/server-mode.md) | Concepts and configuration through a hub |
| [p2p Mode](docs/p2p-mode.md) | Discovery, master election, and device identity |
| [p2p across networks](docs/p2p-rendezvous.md) | Rendezvous discovery and relay |
| [Configuration](docs/configuration.md) | Every CLI option and `HSYNC_*` variable |
| [Scheduling & Automation](docs/scheduling.md) | Cron, systemd timers, and alerts |
| [Examples](docs/examples.md) | Backups, mirrors, NAS, photos, and multi-device setups |
| [Usage](docs/usage.md) | CLI overview, log labels, and error handling |
| [Protocol](https://github.com/albertsdk/hsync-common/blob/main/docs/protocol.md) | Shared, versioned wire contract |

## Part of the HSYNC ecosystem

| Project | Role |
| --- | --- |
| [HSYNC Main](https://github.com/albertsdk/hsync) | Umbrella overview and project chooser |
| [HSYNC Desktop](https://github.com/albertsdk/hsync-desktop) | Graphical desktop application |
| [HSYNC Server](https://github.com/albertsdk/hsync-server) | Optional central hub |
| [HSYNC Rendezvous](https://github.com/albertsdk/hsync-rendezvous) | Optional cross-network peer discovery and relay |
| [HSYNC Common](https://github.com/albertsdk/hsync-common) | Shared library and protocol |
| [HSYNC WD My Cloud OS5](https://github.com/albertsdk/hsync-wd-os5) | NAS package and web UI |
| HSYNC Android | Android app *(in development; repository not yet public)* |

## Security and contributing

Report vulnerabilities through GitHub's private advisory page:
**[Report a vulnerability](https://github.com/albertsdk/hsync-client/security/advisories/new)**.
See [SECURITY.md](SECURITY.md) for supported versions.

Development setup, tests, and contribution guidelines are in
[CONTRIBUTING.md](CONTRIBUTING.md); the people behind the project are listed in
[CONTRIBUTORS.md](CONTRIBUTORS.md). See the [Changelog](CHANGELOG.md),
[Roadmap](ROADMAP.md), and [open issues](https://github.com/albertsdk/hsync-client/issues).
If HSYNC is useful to you, consider **starring the repository** to help others
discover it.

## A note from the maintainer

HSYNC started from a personal need: replicating a folder from a PC or an Android
device to a NAS, mainly for backup. None of the tools I tried met all my
requirements, so I built one, and used it to learn the languages, algorithms,
and frameworks involved along the way. What began as a hobby has grown into a
complete ecosystem under continuous development.

HSYNC is developed in spare time. Please keep that in mind when you open an
issue or a pull request: we are all doing our best to build something useful
together.

## License & disclaimer

Distributed under the [BSD 3-Clause License](LICENSE).

> [!WARNING]
> HSYNC can create, overwrite, move, and delete files. Misconfiguration, software
> defects, or unexpected conditions may result in data loss or corruption. Test
> with non-critical data first and always maintain verified, independent backups.

This disclaimer supplements, and does not replace, the warranty disclaimer and
limitation of liability of the [BSD 3-Clause License](LICENSE): the software is
provided "as is", without warranty of any kind.
