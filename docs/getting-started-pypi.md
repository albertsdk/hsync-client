# Getting Started — PyPI package

This page installs `hsync-client` from
[PyPI](https://pypi.org/project/hsync-client/) into an isolated Python
environment. Use it when the host already runs Python 3.12–3.14 and you prefer
the standard Python tooling (`pipx`, `uv`, `pip`) to a downloaded binary.

> **Another method instead?** The [Getting Started](getting-started.md) chooser
> lists every option. The prebuilt binary needs no Python runtime at all.

## Prerequisites

- Linux, macOS or Windows with Python 3.12, 3.13 or 3.14
- [`pipx`](https://pipx.pypa.io/) (recommended) or
  [`uv`](https://docs.astral.sh/uv/)

## Install

```bash
pipx install hsync-client
```

With `uv`:

```bash
uv tool install hsync-client
```

Pin an exact release when the host must not upgrade on its own (replace the
version with the release you want, for example `1.2.1`):

```bash
pipx install "hsync-client==VERSION_NUMBER"
```

## Verify the installation

```bash
hsync --version
```

## Manage and update

```bash
pipx upgrade hsync-client
pipx uninstall hsync-client
```

## Next

`pipx` puts the `hsync` script on your `PATH`, so the sync commands are identical
to the binary install. Pick the operating mode and run your first sync:

- [Getting Started — p2p Mode](getting-started-p2p.md) — device-to-device, no
  server
- [Getting Started — Server Mode](getting-started-server.md) — through your own
  HSYNC server

## Notes

- `hsync-client` depends on the matching `hsync-common` release (the shared
  protocol library), so `pipx` installs and upgrades both together.
- Continuous sync usually runs as a service. When installing from PyPI, keep the
  process under your own supervisor; the packaged service unit is shown in the
  [Debian package guide](debian-package.md).
- Python 3.11 and older are not supported by this package. On such a host use a
  release binary or the distribution package instead.
