# Installation

There are three ways to get the HSYNC client: download a **prebuilt binary** from
a GitHub Release (recommended for most users), install the **PyPI package** on a
Python 3.12–3.14 host, or **build it from source**.

This page is the **asset reference** — which file to download for your platform
and how to verify it. Step-by-step install procedures live in the
[Getting Started](getting-started.md) chooser; pick a method there and follow
exactly one page.

## Available formats

Every release publishes all the assets below for every supported platform. Pick
the row that matches your OS and architecture, then follow the corresponding
procedure.

| Format | OS | Architecture | Asset name | Procedure |
| ------ | -- | ------------ | ---------- | --------- |
| Installer script | <img src="assets/os/linux.svg" alt="Linux" width="16" height="16"> <img src="assets/os/apple.svg" alt="macOS" width="16" height="16"> Linux/macOS | x86-64/ARM64 | `install.sh` | [Installer script](getting-started-script.md) |
| Standalone binary | <img src="assets/os/linux.svg" alt="Linux" width="16" height="16"> Linux | x86-64 | `hsync-client-<version>-linux-amd64.tar.gz` | [Standalone binary](getting-started-binary.md) |
| Standalone binary | <img src="assets/os/linux.svg" alt="Linux" width="16" height="16"> Linux | ARM64 | `hsync-client-<version>-linux-arm64.tar.gz` | [Standalone binary](getting-started-binary.md) |
| Standalone binary | <img src="assets/os/apple.svg" alt="macOS" width="16" height="16"> macOS | Apple Silicon | `hsync-client-<version>-darwin-arm64.tar.gz` | [Standalone binary](getting-started-binary.md) |
| Standalone binary | <img src="assets/os/apple.svg" alt="macOS" width="16" height="16"> macOS | Intel | `hsync-client-<version>-darwin-amd64.tar.gz` | [Standalone binary](getting-started-binary.md) |
| Standalone binary | <img src="assets/os/windows.svg" alt="Windows" width="16" height="16"> Windows | x86-64 | `hsync-client-<version>-windows-amd64.zip` | [Standalone binary](getting-started-binary.md) |
| Windows installer | <img src="assets/os/windows.svg" alt="Windows" width="16" height="16"> Windows | x86-64 | `hsync-client-<version>-windows-amd64-setup.exe` | [Windows installer](getting-started-windows.md) |
| Debian package | <img src="assets/os/debian.svg" alt="Debian" width="16" height="16"> <img src="assets/os/ubuntu.svg" alt="Ubuntu" width="16" height="16"> Debian/Ubuntu | amd64 | `hsync-client_<version>_amd64.deb` | [Debian package](getting-started-deb.md) |
| Debian package | <img src="assets/os/debian.svg" alt="Debian" width="16" height="16"> <img src="assets/os/ubuntu.svg" alt="Ubuntu" width="16" height="16"> Debian/Ubuntu | arm64 | `hsync-client_<version>_arm64.deb` | [Debian package](getting-started-deb.md) |
| Debian package | <img src="assets/os/debian.svg" alt="Debian" width="16" height="16"> <img src="assets/os/ubuntu.svg" alt="Ubuntu" width="16" height="16"> Debian/Ubuntu | armhf | `hsync-client_<version>_armhf.deb` | [Debian package](getting-started-deb.md) |
| RPM package | <img src="assets/os/redhat.svg" alt="Red Hat" width="16" height="16"> <img src="assets/os/fedora.svg" alt="Fedora" width="16" height="16"> RHEL/Rocky/Alma/Fedora | x86_64 | `hsync-client-<version>-1.el9.x86_64.rpm` | [RPM package](getting-started-rpm.md) |
| RPM package | <img src="assets/os/redhat.svg" alt="Red Hat" width="16" height="16"> <img src="assets/os/fedora.svg" alt="Fedora" width="16" height="16"> RHEL/Rocky/Alma/Fedora | aarch64 | `hsync-client-<version>-1.el9.aarch64.rpm` | [RPM package](getting-started-rpm.md) |
| WD OS5 installer | <img src="assets/os/mycloud.svg" alt="WD My Cloud" width="16" height="16"> WD My Cloud OS5 | model-specific | `<MODEL>_hsync_<version>.bin` | [hsync-wd-os5](https://github.com/albertsdk/hsync-wd-os5) |
| Checksums | all | all | `SHA256SUMS` | [Verify the download](#verify-the-download) |

> **Note**: the assets in this table share the `hsync-client` prefix; the WD OS5
> `.bin` installers live on the [hsync-wd-os5 releases](https://github.com/albertsdk/hsync-wd-os5/releases/latest) instead.
>
> The [PyPI package](getting-started-pypi.md) is not a release asset, so it has
> no row here: it is published for Python 3.12–3.14 hosts.
>
> Binary archives use
> hyphens (`hsync-client-<version>-<target>.tar.gz`) while Debian packages
> follow the Debian convention with underscores (`hsync-client_<version>_<arch>.deb`).
> Both contain the same `hsync` executable.

Every `hsync-client` tag (`vX.Y.Z`) publishes its assets on the
[client Releases page](https://github.com/albertsdk/hsync-client/releases/latest); the
WD OS5 `.bin` installers are published by
[hsync-wd-os5](https://github.com/albertsdk/hsync-wd-os5/releases/latest). Building
from source is covered in
[Getting Started — From source](getting-started-source.md).

## Verify the download

Each release ships a `SHA256SUMS` file covering every asset. Always verify your
download before running it:

```bash
# Linux
sha256sum -c SHA256SUMS --ignore-missing
```

```bash
# macOS
shasum -a 256 -c SHA256SUMS --ignore-missing
```

## Next

- [Getting Started](getting-started.md) — pick an install method and run the
  first sync.
- [Configuration](configuration.md) — every CLI option and environment variable.
