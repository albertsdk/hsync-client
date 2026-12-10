<p align="center">
  <img src="docs/assets/hsync-logo-horizontal.svg" alt="HSYNC logo" width="320">
</p>

<h1 align="center">HSYNC Client — <code>hsync</code></h1>

<p align="center">
  <strong>The command-line sync engine for servers, NAS, scripts, and automation.</strong><br>
  One self-contained binary. Real-time or scheduled. Peer-to-peer or through your own server.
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
  <a href="https://github.com/albertsdk/hsync-client/releases/latest"><img src="https://img.shields.io/badge/packages-deb_|_rpm_|_.exe_|_.tar.gz-informational" alt="Package formats: deb, rpm, Windows installer, tarball"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/albertsdk/hsync-client?label=license" alt="License: BSD-3-Clause"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/stack-Python_3-3776AB?logo=python&amp;logoColor=white" alt="Technology stack: Python 3"></a>
</p>

---

**`hsync` keeps a folder identical across your devices.** It runs continuously in
the background, or once per invocation from cron, a systemd timer, or CI. It
speaks ordinary HTTPS and keeps files in their normal format — no vendor account,
no telemetry, no proprietary storage.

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

Continuous mode is the default: changes are applied as they happen. Pass
`--once` for a single cycle and exit — useful in cron, systemd timers, and CI.
See [Sync Modes](docs/sync-modes.md).

## Common jobs

- **Keep a folder in sync** between a laptop, a desktop, and a server, in both
  directions.
- **Back up a folder** one-way to a server or NAS, optionally without propagating
  deletions, so the destination never loses data because a source file was
  removed.
- **Publish a read-only mirror** that other devices download and never modify.
- **Share a drop folder** with a team: a file dropped on one machine lands on the
  others.
- **Schedule a run** with cron or a systemd timer and act on the exit code.

More scenarios, including NAS and photos, are in [Examples](docs/examples.md);
automation is covered in [Scheduling & Automation](docs/scheduling.md).

## Why HSYNC?

- **Your infrastructure.** No vendor account and no telemetry. In Server Mode the
  data goes only to the server you run; in p2p mode there is no central copy.
- **Standard HTTPS.** Uploads and downloads use ordinary HTTP/HTTPS, which is
  more likely to fit restricted networks than a custom protocol or a VPN.
- **Plain files.** The destination folder is browsable on disk; use your own
  backup and search tools.
- **Built for the long run.** A stable device identity, certificate pinning,
  retries, resumable uploads, and a documented event stream for front-ends.

## Capabilities

- Two-way sync, or one-way upload/download and read-only mirrors.
- A filesystem watcher that starts a transfer when a file is saved.
- Block-level delta transfer, SHA-256 verification, and zstd compression.
- `.hsyncignore` rules, conflict handling, retries, and bounded concurrency.
- Server Mode: WebSocket push events, API-key authentication, TLS.
- p2p Mode: mDNS discovery, automatic master election, shared-key authorization,
  trust-on-first-use device identity, optional UPnP and Rendezvous.
- `--once` runs with a documented exit code for automation.
- Troubleshooting aids: structured logs, log labels, and a dry-run preview.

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
| [HSYNC Android](https://github.com/albertsdk/hsync-android) | Android app *(in development)* |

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

## 🙋‍♂️ A note from the maintainer

This project was born out of the need for a system capable of replicating the
contents of a folder from a PC or Android device to a NAS, primarily for backup
purposes. Several solutions were already available, but I couldn't find one that
met all my requirements. This led to the somewhat questionable decision to
develop one from scratch, while also providing an opportunity to gain a deeper
understanding of programming languages, algorithms, frameworks, and related
technologies.

Originally conceived as a hobby project, HSYNC has been under continuous
development ever since. I believe it has now evolved to the point where its
capabilities are comparable to those of commercial solutions, while also offering
some distinctive features. As a result, it may also be suitable for deployment in
certain production environments.

HSYNC is a passion project that I primarily develop and maintain in my spare
time. Please keep this in mind when interacting with the project: we're all doing
our best to build something great together, but this is not a paid, full-time job
for any of us.

## Disclaimer

> [!WARNING]
> **HSYNC manipulates files and directories** — it creates, overwrites, moves, and deletes data.
> Misconfiguration, software defects, or other unforeseen conditions may lead to **data loss or
> corruption**. **Use at your own risk and always keep verified, independent backups.**

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE, AND NONINFRINGEMENT. Although the author has implemented reasonable safety measures, IN NO EVENT SHALL THE AUTHOR OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES, OR OTHER LIABILITY — including, without limitation, any direct, indirect, incidental, special, exemplary, or consequential damages, loss of data, or business interruption — WHETHER IN AN ACTION OF CONTRACT, TORT, OR OTHERWISE, ARISING FROM, OUT OF, OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

This disclaimer supplements, and does not replace, the warranty disclaimer and limitation of liability provisions of the [BSD 3-Clause License](LICENSE), which govern this software.

## License

Distributed under the [BSD 3-Clause License](LICENSE).
