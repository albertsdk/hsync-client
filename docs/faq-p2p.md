# FAQ — p2p Mode

> For Server Mode FAQ, see [FAQ — Server Mode](faq-server.md).
> For common questions (reset, deletions, conflicts, file watcher,
> `.hsynckeep`), see [FAQ — Common](faq.md).

## General

**Q: What is HSYNC p2p Mode?**
Devices sync files directly, without a central server: over the local network
(mDNS) or, across networks, through a discovery server. One device is elected
**master** and serves files to the others (**slaves**).

**Q: Is the server required for HSYNC to work?**
No. Across different networks the devices find each other through a discovery
server: see [Sync across networks](p2p-rendezvous.md). Writes are authorized by
a shared secret (`HSYNC_P2P_PASSPHRASE` or `HSYNC_P2P_KEY`): see
[Security & Safety](#security--safety).

**Q: Can I use both Server Mode and p2p Mode at the same time?**
No. Each HSYNC instance runs in one mode at a time.

## Security & Safety

**Q: How does HSYNC keep my files safe in p2p mode?**
- All traffic uses HTTPS/WSS (TLS).
- A shared secret (`HSYNC_P2P_PASSPHRASE`, or the raw `HSYNC_P2P_KEY`)
  authenticates peers.
- The master's certificate is pinned on first use. If its fingerprint changes,
  the connection is refused.
- Without a shared secret, devices are logged as `(unauthenticated)`: you can
  see which device made a change, but there is no cryptographic guarantee.

**Q: Can I restrict which devices can write to the master?**
Yes. Set the same shared password (`HSYNC_P2P_PASSPHRASE`, 12+ characters) or
raw key (`HSYNC_P2P_KEY`, 32+ characters) on all devices. The master refuses
writes from slaves that don't present it. Without a shared secret only reads
work, and each run must be acknowledged with `--allow-unauthenticated-p2p` or
at a terminal prompt.

**Q: How do I confirm a new master?**

An unknown master is never trusted implicitly. With the default `ask` policy the
client prompts on a terminal and pins the fingerprint when you answer yes. With
no terminal (service, container, desktop, mobile) it refuses the master and logs
a `[PAIRING NEEDED]` line; the desktop and mobile apps show a confirmation
dialog instead. There are two ways to trust it.

**Verify the fingerprint out of band, then pin it (most secure).**

1. On the master device, read its certificate fingerprint through a channel you
   trust (its own screen or console, not the network you are joining):

   ```bash
   openssl x509 -in ~/.local/state/hsync/device/p2p_master_cert.pem \
     -noout -fingerprint -sha256
   ```

   If you set `HSYNC_DEVICE_DIR`, use `"$HSYNC_DEVICE_DIR/p2p_master_cert.pem"`.

2. On the slave, start with `--p2p-trust strict`. The log shows the master's
   device ID and address in the `[PAIRING NEEDED]` line, and the apps show the
   fingerprint the slave observed.

3. Compare the two fingerprints. They must match exactly (case, colons and
   spaces are ignored).

4. If they match, pin it on the slave:

   ```bash
   hsync trust peer add AbCdEfGhIjKlMnOpQrStU sha256:FINGERPRINT --bucket photos
   ```

   `AbCdEfGhIjKlMnOpQrStU` is the master's device ID from the `[PAIRING NEEDED]`
   line, `photos` is your bucket, and `FINGERPRINT` is the verified
   64-character fingerprint.

5. Start the sync again: the pinned master is accepted.

**On a network you already trust (simpler).**

Run the slave once with `--p2p-trust accept-new`: it pins the master on first
use. Then restart it with `--p2p-trust strict`; from then on only a changed
fingerprint is refused.

**Q: The master's certificate fingerprint changed (`[FINGERPRINT CHANGED]`) — what do I do?**

The master generated a new certificate (for example its `p2p_master_cert.pem`
was deleted) while keeping the same device ID. Peers refuse it as a possible
man-in-the-middle and log the exact recovery commands. If you can verify the new
fingerprint out of band, re-pin it:

```bash
hsync trust peer add MASTER_DEVICE_ID sha256:NEW_FINGERPRINT --bucket BUCKET_NAME
```

To forget the pin and be prompted again at the next connection:

```bash
hsync trust peer remove MASTER_DEVICE_ID --bucket BUCKET_NAME
```

List the current pins with `hsync trust peer list` (add `--json` for scripts).

**Q: The client reports "Rendezvous '…' trust failed: the certificate fingerprint does not match the accepted pin" — what do I do?**
The discovery server uses a self-signed certificate that you pin. A self-hosted
one generates a new certificate at every start unless its operator runs it with
`--identity PATH`, so **a restart changes the fingerprint**. The client prints
the presented fingerprint and the commands to fix it:

- If the change is expected, verify the new fingerprint out of band and re-pin
  it with `hsync trust rendezvous-server add HOSTNAME sha256:NEW_FINGERPRINT`
  (or pass `--rendezvous-server-fingerprint NEW_FINGERPRINT` on this run).
- To forget the pin and be prompted again, run
  `hsync trust rendezvous-server remove HOSTNAME`.
- Ask the operator to persist the node identity (`--identity`) and publish its
  stable fingerprint.

Meanwhile the client **keeps syncing on the local network** and does not
contact the discovery server again until you pin it. See
[Sync across networks](p2p-rendezvous.md) and the node's
[FAQ](https://github.com/albertsdk/hsync-rendezvous/blob/main/docs/faq.md).

**Q: What is the "hello" handshake?**
Without a shared secret, the slave just announces its device ID to the master,
so the logs show who is connected. It is not authentication: the log carries an
explicit `(unauthenticated)` qualifier.

## Master election

**Q: How does master election work?**
A deterministic rule picks the master: a master already serving keeps the role;
then `--prefer-master` wins over ordinary peers; then bidirectional sync
direction is preferred; the lowest device ID breaks the remaining ties. How it
works inside: [p2p internals](internal/p2p-internals.md).

**Q: What happens if the master goes offline?**
The remaining slaves hold a new election. No data is lost, since every slave
has a local copy. Deletions made while no master is reachable are recorded
locally and propagate when a master is back, instead of the file being
downloaded again.

**Q: Can I prefer a specific device as the master, or exclude one?**
Yes. `--prefer-master` makes a device preferred over peers that do not set it
(one already serving keeps the role). `--never-master` keeps a device always a
slave.

## Networks and ports

**Q: How do I keep multiple sets of devices separate on the same LAN?**
Use `--group`. Only devices with the same group name see each other.

**Q: Can I sync devices that are not on the same local network, or across VLANs?**
Yes. mDNS only works within one subnet, so point every device of the group at
the same discovery server (`--rendezvous-server HOST` or
`HSYNC_RENDEZVOUS_SERVER_ENDPOINTS`). See [Sync across
networks](p2p-rendezvous.md). Server Mode is the alternative if you prefer a
central hub.

**Q: Can I sync over Wi-Fi and wired Ethernet?**
Yes, as long as the devices are on the same subnet.

**Q: Do I need to set up port forwarding on my router?**
Not for local-network sync. For cross-network groups, the master's sync port
must be reachable: the client can map it with UPnP when you opt in
(`--map-data-port` / `HSYNC_MAP_DATA_PORT=true`), otherwise forward it on the
router. If the discovery server relays the bucket (by default, one protected with
group keys), the master need not be reachable at all: see
[Sync across networks](p2p-rendezvous.md).

**Q: What happens when the network has no UPnP gateway, or the router refuses the mapping?**
With no gateway at all (phone hotspot, guest network), the client reports it and
keeps syncing locally; other networks sync through the discovery server's
relay. If the router refuses the mapping, the client warns you with the port to
forward by hand. See
[Troubleshooting → The router refused the automatic port mapping](troubleshooting.md#the-router-refused-the-automatic-port-mapping-upnp_refused).

**Q: Can two devices on mobile data (hotspot, data SIM) sync with each other?**
Yes, through a discovery server that relays the bucket: by default one protected
with group keys on the server, or any bucket if the server runs with
`--relay-open-buckets`. The
client logs `[RELAY]` when that path is in use. It is the last resort, after
every direct address failed, because it adds a network hop and uses the
server's bandwidth.

**Q: What ports does p2p mode use?**
One TLS port, `--listen-port` (default `0` = a free port is picked), for both
file transfers and the real-time event stream. There is no plaintext fallback.

## Device Identity

**Q: What is the device ID and what is `HSYNC_DEVICE_DIR` for?**
Every installation has one persistent device identity: a stable 21-character
device ID plus the TLS keypair for p2p. They live in the device directory, by
default `$XDG_STATE_HOME/hsync/device/` (or `~/.local/state/hsync/device/`),
which `HSYNC_DEVICE_DIR` overrides. Fingerprint pins are tied to the device ID.
See [p2p Mode → Device Identity](p2p-mode.md#device-identity).

**Q: How do I give a device a recognisable name?**
Run `hsync device rename "Office NAS"`, or set `HSYNC_DEVICE_NAME` for a
service. The default is the host name. The name is only a label: the device ID
stays the identity. See [Configuration → Device name](configuration.md#device-name).

**Q: Do I need to set `HSYNC_DEVICE_DIR` on every device?**
No. With one installation per device the default is correct. Set it only to run
several instances on the same host that must count as distinct devices, or to
keep hsync state outside the default directory.

**Q: Why don't two instances on the same machine discover each other?**
They share one device identity, so a second instance with the same bucket is
ignored as "self" (or clashes on mDNS registration). Give each instance its own
device directory:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" HSYNC_DEVICE_DIR=~/.local/state/hsync/device-alt \
  hsync p2p -b photos -p ~/Other
```

Different buckets need no change.

**Q: What happens if I copy the device directory to another machine?**
That clones the device identity: two machines present the same device ID, and
HSYNC refuses to sync with the clone. Peers log `[SECURITY] Duplicate device
identity detected` (the desktop app raises a **Duplicate Device Identity**
notification). Give each machine its own identity: delete the copied device
directory (HSYNC regenerates it on the next run) or point the machine at a fresh
location:

```bash
HSYNC_P2P_PASSPHRASE="a-long-shared-password" HSYNC_DEVICE_DIR=~/.local/state/hsync/device-this-machine \
  hsync p2p -b photos -p ~/Photos
```

> **Trusted-network note (no shared secret):** without a shared secret the
> device ID a peer declares is not verified, so a malicious peer could use
> another peer's ID and get it refused. Writes are refused by default in that
> mode, so the risk is marginal compared with the accidental clone this check
> is meant for.

## Files & Performance

**Q: Is there a file size limit in p2p mode?**
Each incoming file is capped at 10 GB by default. Change it with
`--max-inbound-size MB` (`0` = no cap).

**Q: Does p2p mode use a lot of bandwidth?**
Only changed files are transferred, and compression and delta transfer reduce
it further. You can also set bandwidth limits.

## Debian Package

**Q: How do I configure the systemd service for p2p mode?**
The packaged unit runs `hsync p2p` in continuous mode. Edit
`/etc/hsync/hsync.conf` (not `hsync.env`):

```ini
HSYNC_BUCKET="mybucket"
HSYNC_PATH="/path/to/sync"
HSYNC_P2P_PASSPHRASE="a-long-shared-password"    # required for writes (a keyless p2p is read-only)
```

Then `systemctl restart hsync`. See [Debian package](debian-package.md).
