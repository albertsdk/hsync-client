# Platform limits

File content, names and deletions sync the same way on Linux, Windows and
macOS. Metadata a platform cannot represent is mapped explicitly, and the few
cases that cannot be represented are skipped with a warning in the log.

| Area | Linux / macOS | Windows |
|---|---|---|
| File names | any POSIX name | names Windows cannot store are rejected on every platform, so a bucket stays portable (see [File names](#file-names)) |
| Permissions | POSIX modes synchronise as-is | only the owner-write bit exists: it maps to the **Read-only** attribute; group/other bits are not represented |
| ACLs | not synchronised | not synchronised |
| Symlinks | created as symlinks | need Developer Mode (or elevation); otherwise each link is skipped with a warning |
| Long paths | no total-path limit | an absolute path over 259 characters is skipped with a warning |
| Case sensitivity | case-sensitive | `foo` and `Foo` cannot coexist (see [File names](#file-names)) |
| Hidden files | dotfiles / `.hsyncignore` patterns | same; the Windows hidden attribute is not synchronised |
| Timestamps | nanosecond mtime | FAT/exFAT's 2-second granularity can hide a same-size edit until the content changes |
| LAN addresses | IPv4 and IPv6 (ULA/global) over mDNS; IPv6 link-local is not advertised | same |
| State & identity files | mode `0700`/`0600` under `~/.local/state/hsync` | protected by the user-profile ACL (`%USERPROFILE%`) |
| TLS trust | the platform's CA store | the platform's CA store; certificate pinning and `--ca-cert` are the portable path |

## Permission model

On a device that cannot represent full POSIX modes, peers compare only
writable vs read-only, so a POSIX `600` and a Windows `644` never bounce back
and forth. Changes between writable and read-only still propagate both ways.
Directory permissions are not converged when either side is limited.

## Upgrading an existing install

If your files were first synced by an older build, run `hsync state reset` once:
it re-records every file (at the cost of one full re-hash). It is needed for:

- a Windows install created by an earlier build;
- a Linux or Windows install with **non-NFC** names (typically a tree created
  on macOS), whose history would otherwise not match.

## File names

A name must be storable **identically on every device**. These are not
allowed: `< > : " / \ | ? *` and control characters, a trailing dot or space,
reserved names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`, with
or without an extension), components over 255 bytes, and `.`/`..`.

Such an entry is **left out of the sync and reported**: the scan warns once and
names the first few paths. It is never renamed, because that would stop the
copies from agreeing. Rename it locally (or add an ignore rule) and the next
scan picks it up. The server refuses these names too (`400`, `HSYNC-1007`).

**Case:** devices on a case-sensitive filesystem keep `foo` and `Foo` as two
files. A device whose filesystem folds case holds only one:

- If the bucket has a single spelling, the local file is renamed to it when only
  the case differs.
- If the bucket holds two files differing only by case, nothing is renamed,
  overwritten or deleted; the pair is reported in the problems badge until one
  is renamed on a device that supports both.

A capitalisation-only rename is a normal rename and propagates.

Names that differ only by Unicode normalisation (NFC vs NFD, common in trees
created on macOS) collide on every filesystem: an existing local file wins,
otherwise the lexicographically smallest path is kept and the others are skipped
with a warning.
