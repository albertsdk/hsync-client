# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""
Shared pytest fixtures for the hsync-client test suite.
"""

import os
import shutil
import signal
import subprocess
import sys
from collections.abc import Generator
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from hsync_common.defaults import MIN_FREE_DISK_SPACE_MAX

from .p2p_helpers import (  # noqa: F401
    _upload_form_fields,
    p2p_bucket,
    p2p_master_dir,
    p2p_slave_dir,
    response_body,
)


@pytest.fixture(autouse=True)
def _restore_config_after_test() -> Generator[None]:
    """Snapshot the process-wide ``CONFIG`` and ``DEBUG`` around every test.

    Tests patch ``CONFIG`` in place (``LOCAL_BUCKET``, directions, limits) far
    more often than through ``monkeypatch``.  The cache resets below clear the
    stores but not the configuration dict itself, so a temp path or a mode flag
    would otherwise leak into whichever test runs next.  Restore the same dict
    object in place: every module holds a reference to it.
    """
    import copy

    from hsync_client.config import model as cfg_mod

    saved_config = copy.deepcopy(dict(cfg_mod.CONFIG))
    saved_debug = cfg_mod.DEBUG
    yield
    cfg_mod.CONFIG.clear()
    cfg_mod.CONFIG.update(saved_config)
    cfg_mod.DEBUG = saved_debug


@pytest.fixture(autouse=True)
def _reset_deletion_guard():
    """Give every test a guard holding nothing: its state is process-wide."""
    from hsync_client.sync import deletion_guard

    deletion_guard.reset()
    yield
    deletion_guard.reset()


@pytest.fixture(autouse=True)
def _reset_p2p_link_activity():
    """Give every test a fresh serving-master link stamp (test isolation).

    ``hsync_client.p2p.link`` holds the data-plane evidence process-wide: a test
    that runs a serving server must not leave a "connected" verdict behind for
    the next test's link-status assertions.
    """
    from hsync_client.p2p import link as p2p_link

    p2p_link.reset_master_datapath_activity()
    yield
    p2p_link.reset_master_datapath_activity()


@pytest.fixture(autouse=True)
def _drain_loguru_sinks():
    """Drain the asynchronous log sinks after every test.

    ``setup_logging`` installs ``enqueue=True`` sinks bound to pytest's captured
    stdout. A record still queued when the capture closes makes loguru's writer
    thread fail with ``ValueError: I/O operation on closed file`` and print a
    "Logging error in Loguru Handler" block — noise that does not fail the test
    but hides real ones. Waiting for the queue here (then dropping the handlers,
    so the next test starts clean) keeps the run silent.
    """
    from loguru import logger

    yield
    logger.complete()
    logger.remove()


@pytest.fixture(autouse=True)
def _no_master_refusal_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the slave's post-disconnect port probe off the network.

    ``_run_as_slave`` dials the master's port after a WebSocket drop; unit tests
    build masters with LAN-looking addresses, so a real dial would leave the
    machine. The probe's own tests import the original function directly.
    """
    monkeypatch.setattr(
        "hsync_client.p2p.handler._master_refuses_connections", lambda _host, _port: False
    )


@pytest.fixture(autouse=True)
def _reset_realtime_pools():
    """Give every test a fresh realtime/transfer pool (test isolation).

    The realtime operation pools (``p2p_websocket`` slave ops, ``remote_websocket``
    realtime uploads, ``sync`` transfer executor) are process-wide singletons.
    Without a reset, an operation queued but not yet executed by test A could
    run during test B — reading test B's patched CONFIG — and slow tests would
    see workers still busy from earlier tests.
    """

    from hsync_client.p2p.ws import runtime as p2p_websocket
    from hsync_client.remote import websocket as remote_websocket
    from hsync_client.sync import transfers as sync_mod

    yield

    for module, attr in (
        (p2p_websocket, "_realtime_executor"),
        (remote_websocket, "_remote_upload_executor"),
        (sync_mod, "_transfer_executor"),
    ):
        executor = getattr(module, attr, None)
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)
            setattr(module, attr, None)


@pytest.fixture(autouse=True)
def _reset_warning_channel():
    """Give every test a fresh warning dedup/standing state (test isolation).

    ``events._warning_seen`` and ``events._warning_sources`` are process-wide: a
    warning one test raised would otherwise stay standing for the next one, and
    the retraction it publishes would look like a real transition.
    """
    from hsync_client.telemetry import events

    events.reset_warning_dedup()
    yield
    events.reset_warning_dedup()


@pytest.fixture(autouse=True)
def _prevent_os_environ_leakage(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Snapshot ``os.environ`` before each test and remove any keys added
    by the test afterwards.

    Tests that manipulate ``os.environ`` directly (without ``monkeypatch``)
    can leak variables into later tests.  This fixture acts as a safety net:
    it records the full set of keys before the test and deletes any new keys
    that appear when the test finishes.
    """
    before = set(os.environ.keys())
    yield
    after = set(os.environ.keys())
    added = after - before
    for key in sorted(added):
        monkeypatch.delenv(key, raising=False)


# HSYNC_* keys that ``_isolate_device_state`` manages (it overrides them with
# per-test temp dirs via ``monkeypatch.setenv``). The global scrub must NOT
# touch them: autouse-fixture ordering is not declaration order, so the scrub
# can run *after* ``_isolate_device_state`` and would otherwise delete the
# isolation values it just set.
_ISOLATION_MANAGED_HSYNC_KEYS = frozenset(
    {"HSYNC_DEVICE_DIR", "HSYNC_LOCKS_DIR", "HSYNC_STATE_DIR"}
)


@pytest.fixture(autouse=True)
def _scrub_hsync_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Scrub every ``HSYNC_*`` inherited from the developer's environment.

    The client and server read their configuration exclusively from ``HSYNC_*``
    env vars, so a shell-exported ``HSYNC_API_KEY`` / ``HSYNC_MAX_CONCURRENT_
    TRANSFERS`` / … would otherwise leak into assertions (e.g. ``EnvSettings``
    defaults, autotune-managed-keys) and make tests depend on the execution
    environment. ``monkeypatch.delenv`` restores the original values on
    teardown; tests that set their own ``HSYNC_*`` (via ``monkeypatch.setenv``
    or directly) still work because they run after this scrub.

    ``_ISOLATION_MANAGED_HSYNC_KEYS`` is excluded: those are managed by
    ``_isolate_device_state`` and must survive the scrub.
    """
    for key in [
        k for k in os.environ if k.startswith("HSYNC_") and k not in _ISOLATION_MANAGED_HSYNC_KEYS
    ]:
        monkeypatch.delenv(key)


@pytest.fixture(autouse=True)
def _isolate_device_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Keep every test away from the developer's real device identity and locks.

    The persistent device identity (``hsync_client.runtime.identity``) and the
    per-directory instance lock default to the OS state directory;
    without isolation, in-process runs (CliRunner) would read/write the real
    ``~/.local/state/hsync``. Point both at a
    per-test temp dir, reset the identity cache around each test, and release
    any lock an in-process run forgot to release.

    The isolation dirs live in a sibling of *tmp_path* (inside the pytest
    basetemp, so pytest cleans them up) rather than inside *tmp_path* itself:
    many tests use *tmp_path* as ``LOCAL_BUCKET``, and the installation
    ``state DB`` opened under ``HSYNC_STATE_DIR`` would otherwise be
    created inside the bucket — showing up as a syncable, listed file whose
    second-granularity mtime breaks listing-based assertions (it is created
    lazily at the first store access, so it sorts unpredictably against the
    bucket's own files).
    """
    isolation_root = tmp_path.parent / f"{tmp_path.name}-isolation"
    monkeypatch.setenv("HSYNC_DEVICE_DIR", str(isolation_root / "hsync_device"))
    monkeypatch.setenv("HSYNC_LOCKS_DIR", str(isolation_root / "hsync_locks"))
    monkeypatch.setenv("HSYNC_STATE_DIR", str(isolation_root / "hsync_state"))
    from hsync_client.runtime.identity import InstanceLock, reset_device_identity_cache

    reset_device_identity_cache()
    yield
    reset_device_identity_cache()
    InstanceLock.release_all()


@pytest.fixture(autouse=True)
def reset_sync_state_stores() -> None:
    """Reset the global sync-state store cache before each test.

    ``hsync_client.state.sync_state._registry`` is the module-level per-folder store
    cache.  Tests that patch ``CONFIG`` to a temp dir populate entries that
    survive into later, unrelated tests that also import ``sync_state``.
    Clearing it here gives every test a clean slate.
    """
    from hsync_common.models.sqlstore import reset_state_db_cache

    from hsync_client.state import sync_state, tombstones
    from hsync_client.state.backend import reset_bucket_folder_cache

    sync_state._registry.clear()
    tombstones._registry.clear()
    reset_bucket_folder_cache()
    reset_state_db_cache()


@pytest.fixture
def mock_inventory_store(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Replace the per-bucket P2P inventory store with a mock.

    Unit tests that drive ``_run_as_master``/``run_p2p_mode`` with mock servers
    never reach ``_stop_p2p_serving`` — the production path that closes the
    real store — so a real ``P2PInventoryStore`` would leak its SQLite
    connection into whichever later test triggers a GC pass.
    """
    from hsync_client.p2p.inventory import P2PInventoryStore

    store = MagicMock()
    monkeypatch.setattr(P2PInventoryStore, "for_bucket", lambda *_args, **_kwargs: store)
    return store


@pytest.fixture(autouse=True)
def _reset_clock_offset() -> Generator[None]:
    """Clear the process-wide clock offset around each test.

    The P2P startup NTP probe runs on a background thread; a slow probe from a
    previous test must not leak its offset. Tests that need a specific offset
    set it themselves.
    """
    from hsync_common.clock import offset_store

    offset_store.clear()
    yield
    offset_store.clear()


@pytest.fixture(autouse=True)
def _stub_p2p_ntp_probe(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Do not spawn real SNTP workers from in-process ``run_p2p_mode`` tests.

    ``test_timesync`` exercises the real launcher (with the probe body mocked).
    """
    if getattr(request.module, "__name__", "").endswith("test_timesync"):
        return
    monkeypatch.setattr(
        "hsync_client.net.timesync.start_ntp_clock_offset_probe",
        lambda logger=None: None,
    )


@pytest.fixture(autouse=True)
def deterministic_cli_output(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Force plain, uncolored CLI output for every test.

    Typer forces a colored terminal whenever ``GITHUB_ACTIONS`` (or
    ``FORCE_COLOR``/``PY_COLORS``) is set, so on CI its Rich highlighter wraps
    option names like ``--prefer-master`` in ANSI codes, splitting the substring
    and breaking assertions on ``result.output``. That decision is baked into
    ``typer.rich_utils.FORCE_TERMINAL`` at import time, so clearing the env vars
    later is useless; instead we override the module global, which
    ``_get_rich_console`` re-reads on every call. ``False`` disables color/style
    entirely while still honouring an explicit ``COLUMNS`` (unlike ``TERM=dumb``,
    which would clamp width to 80 and wrap width-sensitive help tests).
    """
    import typer.rich_utils as rich_utils

    monkeypatch.setattr(rich_utils, "FORCE_TERMINAL", False, raising=False)


def _terminate_child_hsync_processes(
    patterns: tuple[str, ...] = ("hsync_client",),
) -> None:
    """Terminate orphaned hsync_client subprocesses of this pytest process.

    The P2P black-box tests spawn ``hsync_client`` subprocesses via
    ``_p2p_start`` (``p2p_helpers.py``). When an assertion fires before the
    test's ``finally: _terminate(...)`` runs — or the kill doesn't reach the
    children in time — stale mDNS peers linger (``PEER_TIMEOUT = 15s``) and
    cascade into later tests (split-brain elections, port conflicts, stale
    rendezvous). ``_terminate`` only handles the ``Popen`` it is given; this
    helper is the safety net for the cases it cannot reach.

    ``pgrep -P <pytest_pid> -f <pattern>`` filters to *direct* children of this
    pytest process only, so unrelated ``hsync_client`` processes running on the
    host (e.g. active development) are never touched. Linux-only by design:
    the P2P BB suite already requires Linux inotify / ``on_closed`` behaviour
    (``file_event_handler.py`` ``SUPPORTS_ON_CLOSED``), so ``pgrep`` is
    guaranteed available. Falls back to a silent skip if ``pgrep`` is missing.

    The common path (no child spawned, i.e. every non-BB test) costs one
    ``pgrep`` and returns without waiting: the grace period is only spent when
    there is actually something to reap. ``patterns`` is injectable so the
    reaping behaviour can be unit-tested with marker children.
    """
    import os
    import signal
    import subprocess
    import time

    pid = os.getpid()

    def _child_pids() -> list[int]:
        pids: list[int] = []
        for pattern in patterns:
            try:
                out = subprocess.run(
                    ["pgrep", "-P", str(pid), "-f", pattern],
                    capture_output=True,
                    text=True,
                    check=False,
                )
            except FileNotFoundError:
                return []  # pgrep missing: nothing to reap (tests own their Popen)
            pids.extend(int(token) for token in out.stdout.split() if token.isdigit())
        return pids

    def _is_running(child: int) -> bool:
        # A zombie keeps its PID until the parent reaps it and SIGTERM cannot
        # clear it, so treat it as gone: otherwise the grace period would be
        # burned on every later test until the Popen is collected.
        try:
            os.kill(child, 0)
        except (ProcessLookupError, PermissionError):
            return False
        try:
            with open(f"/proc/{child}/stat", encoding="utf-8") as stat:
                state = stat.read().rsplit(") ", 1)[1][:1]
        except (OSError, IndexError):
            return True
        return state not in ("Z",)

    pids = _child_pids()
    if not pids:
        return  # nothing spawned: no wait on the common path

    for child in pids:
        try:
            os.kill(child, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass

    deadline = time.monotonic() + 0.3
    while time.monotonic() < deadline:
        if not any(_is_running(child) for child in pids):
            return
        time.sleep(0.02)

    # SIGKILL survivors
    for child in _child_pids():
        try:
            os.kill(child, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass


@pytest.fixture(autouse=True)
def _kill_orphan_hsync_processes() -> Generator[None]:
    """Reap orphaned P2P subprocesses after each test (see helper above).

    Function-scoped because the mDNS cascade happens *between* tests: a peer
    orphaned by test N interferes with the election of test N+1. The common
    path costs one ``pgrep`` and no wait; the SIGTERM→SIGKILL grace period is
    only spent when a child actually exists.
    """
    yield
    _terminate_child_hsync_processes()


# =============================================================================
# Black-box harness (test_bb_*.py)
#
# Behavioural, use-case-driven tests drive the *real* client through its public
# Typer CLI against a *real* hsync-server running as a separate subprocess
# (loopback HTTPS). No internal logic is mocked: only the filesystem (temp
# dirs) and the API key are test fixtures. hsync-server is an optional sibling
# Poetry group (`blackbox`): install it with `poetry install --with blackbox`
# before running this suite.
# =============================================================================

BB_ADMIN_SECRET = "bb0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd"
BB_API_KEY = f"hs_HsyncAdminBuiltinId01_{BB_ADMIN_SECRET}"
BB_CLIENT_CID = "TestClientX1234567890"  # exactly 21 alphanumeric chars per CID_PATTERN

# Base-url -> buckets-dir registry for the module-scoped live servers. Consumed
# by the stress suites (``tests/test_bb_server_stress.py``) for the secondary
# filesystem cross-check of the server bucket (plan §6): the (base_url,
# api_key) tuple alone cannot give the on-disk bucket root. Keyed by base_url
# (unique per server instance — it embeds the port), populated/removed by
# ``live_server`` around its lifetime.
LIVE_SERVER_BUCKETS_DIRS: dict[str, str] = {}


def bb_server_cli_args(base_url: str) -> list[str]:
    """Turn the live-server URL into the ``--server-url`` form of the public CLI.

    The ``server`` subcommand takes one URL (a bare ``HOST:PORT`` is normalized
    to ``https://``); the URL stays the single source of truth in the
    ``live_server`` fixture so no host/port is hardcoded here.
    """
    from urllib.parse import urlparse

    parsed = urlparse(base_url)
    if parsed.hostname is None or parsed.port is None:
        raise ValueError(f"live_server URL must carry host and port: {base_url!r}")
    return ["--server-url", f"{parsed.hostname}:{parsed.port}"]


@dataclass(frozen=True)
class ClientCliResult:
    """Outcome of one real client invocation (``exit_code`` + merged output)."""

    exit_code: int
    output: str


_GIB = 1024**3


def free_space_reserve_above(path: str | Path) -> str | None:
    """Return a ``--min-free-disk-space`` value just above the free space.

    The value stays within the CLI's accepted upper bound
    (``MIN_FREE_DISK_SPACE_MAX``); when the host has more free space than that
    bound, an unsatisfiable reserve cannot be expressed and ``None`` lets the
    caller skip instead of testing the range parser by accident.
    """
    free_gib = shutil.disk_usage(path).free // _GIB
    reserve = (free_gib + 1) * _GIB
    if reserve > MIN_FREE_DISK_SPACE_MAX:
        return None
    return f"{reserve // _GIB}GB"


def run_client_cli(
    args: list[str],
    *,
    env: dict[str, str] | None = None,
    timeout: float = 300.0,
) -> ClientCliResult:
    """Run the shipped client entry point as a subprocess (true black-box).

    The caller supplies the full subcommand argument list (without the program
    name). ``env`` defaults to the current process environment, which the
    autouse isolation fixtures keep scrubbed of developer configuration; pass an
    explicit mapping to inject a wrong key or another test-specific value.
    stdout and stderr are merged so the loguru stream and Typer messages land in
    one ``output`` string, exactly as a terminal would show them.
    """
    run_env = dict(os.environ if env is None else env)
    proc = subprocess.run(
        [sys.executable, "-m", "hsync_client", *args],
        env=run_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout,
    )
    return ClientCliResult(proc.returncode, proc.stdout or "")


# ---------------------------------------------------------------------------
# Black-box test-data helpers
#
# ``bb_sample`` builds reproducible random artefacts (file name + payload +
# seed). Every generated sample is recorded on the test node so that, on
# failure, its name and seed are appended to the report for reproducibility.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BBSample:
    """A reproducible random test artefact."""

    name: str
    payload: bytes
    seed: int

    @property
    def ctx(self) -> str:
        """Context string for reproducibility logs."""
        return f"[bb-sample] name={self.name} seed={self.seed}"


@pytest.fixture
def bb_sample(request: pytest.FixtureRequest):
    """Return a factory that builds reproducible random test data.

    Usage::

        s = bb_sample(size=1024)
        (Path(local_dir) / s.name).write_bytes(s.payload)
        ... assert ..., s.ctx
    """
    import random
    import uuid

    recorded: list[BBSample] = []
    request.node._bb_samples = recorded  # type: ignore[attr-defined]

    def _make(suffix: str = ".txt", size: int = 0, prefix: str = "bb") -> BBSample:
        name = f"{prefix}-{uuid.uuid4().hex[:8]}{suffix}"
        seed = random.randrange(2**32)
        payload = random.Random(seed).randbytes(size) if size else b""
        sample = BBSample(name=name, payload=payload, seed=seed)
        recorded.append(sample)
        return sample

    return _make


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo):
    """On failure, append recorded black-box sample seeds to the report.

    The call-phase report is also stored as ``item.rep_call``, so a fixture's
    teardown can tell whether the test passed (the mesh harness keeps its
    replica trees only for a failure).

    Uses ``hookwrapper=True`` so the default ``TestReport`` is still created
    by pytest's built-in implementation — a plain ``firstresult`` override
    would shadow it and break report-dependent fixture teardown.
    """
    outcome = yield
    if call.when == "call":
        report = outcome.get_result()
        item.rep_call = report  # type: ignore[attr-defined]
        if report.failed:
            samples = getattr(item, "_bb_samples", None)
            if samples:
                report.sections.append(
                    (
                        "bb-samples",
                        "Black-box samples (name + seed for reproducibility):\n"
                        + "\n".join(s.ctx for s in samples),
                    )
                )


def pytest_terminal_summary(terminalreporter, exitstatus, config) -> None:
    """Print the stress aggregate (median + min/max) after the session (plan §7).

    The parametrized stress iterations append their per-run records to
    ``tests.stress_tree.RECORDS``; pytest only invokes hooks defined in
    conftest/plugins (never in test modules), so the aggregation table is
    emitted here. No-op unless a stress suite actually ran and collected
    records: the module is looked up in ``sys.modules`` instead of imported so
    a non-stress session never touches it.
    """
    stress_tree = sys.modules.get("tests.stress_tree")
    if stress_tree is None:
        return
    for line in stress_tree.format_aggregate(stress_tree.aggregate(stress_tree.RECORDS)):
        terminalreporter.write_line(line)


def _free_port() -> int:
    """Reserve and release an ephemeral port for the server's wildcard bind.

    The probe binds ``0.0.0.0`` — what ``hsync_server`` binds by default — not
    loopback: an ephemeral port free on ``127.0.0.1`` can already be taken on
    another local address, in which case the server's wildcard bind fails.
    """
    import socket

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("0.0.0.0", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def _self_signed_cert(cert_dir):
    """Generate a self-signed cert + unencrypted key for loopback HTTPS.

    The server TLS identity follows the shared service-identity model
    (ADR-0037): the private key is stored unencrypted (PKCS#8) and protected by
    filesystem permissions, so no password is passed to the server subprocess.
    """
    import datetime

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.datetime.now(datetime.UTC))
        .not_valid_after(datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    cert_path = cert_dir / "cert.pem"
    key_path = cert_dir / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return str(cert_path), str(key_path)


def _server_env(buckets_dir: str, state_dir: str) -> dict:
    """Build the scrubbed, isolated env for a hsync-server subprocess.

    Every pre-existing ``HSYNC_*`` variable is stripped so the developer's own
    configuration can never leak into the test server. ``HSYNC_BUCKETS`` and
    ``HSYNC_STATE_DIR`` are pointed at per-test temp dirs so neither bucket
    content nor the shared ``state DB`` account store is reused across
    tests — a shared ``state DB`` caused startup ``SQLITE_BUSY`` / stale
    schema collisions when several server modules ran in one session.
    """
    import os

    env = {k: v for k, v in os.environ.items() if not k.startswith("HSYNC_")}
    env.update(
        {
            "HSYNC_ADMIN_KEY": BB_ADMIN_SECRET,
            "HSYNC_BUCKETS": buckets_dir,
            "HSYNC_STATE_DIR": state_dir,
            "HSYNC_RATE_LIMIT_DEFAULT": "1000000/minute",
            "HSYNC_RATE_LIMIT_UPLOAD": "1000000/minute",
            "HSYNC_RATE_LIMIT_DOWNLOAD": "1000000/minute",
            "HSYNC_RATE_LIMIT_DELTA": "1000000/minute",
            "HSYNC_RATE_LIMIT_WEBSOCKET": "1000000/minute",
            "HSYNC_RATE_LIMIT_WS_MESSAGES": "1000000/second",
            "HSYNC_WS_AUTH_TIMEOUT": "5",
            "HSYNC_WS_HEARTBEAT_INTERVAL": "5",
            "HSYNC_WS_HEARTBEAT_TIMEOUT": "3",
            "HSYNC_MIN_FREE_DISK_SPACE": "0",
            "HSYNC_ENABLE_DOCS": "false",
        }
    )
    return env


@pytest.fixture(scope="module")
def live_server(tmp_path_factory):
    """Start the real hsync-server as a *separate subprocess* over loopback HTTPS.

    A subprocess (not an in-process uvicorn thread) is essential for these
    tests to be meaningful:

    * **Isolation of hsync_common globals** — an in-process server shares the
      process-wide ``IgnoreMatcher`` installed by the client's ``run_sync``
      (``set_active_matcher``), so the client's ignore rules would contaminate
      server-side file listing and server-side filtering bugs could never be
      detected.
    * **No settings-cache race** — an in-process server relies on the settings
      cache being populated while the env overrides are set; if any earlier
      test already imported ``hsync_server.main``, the server would silently
      start with the user's real environment.
    * **Clean teardown** — an in-process uvicorn thread routinely failed to
      stop within the join timeout (lingering keep-alive connections).

    The client hard-refuses to send the API key over plain HTTP, so the server
    runs with a self-signed cert and the client is driven with ``--insecure``.
    Yields (base_url, api_key).
    """
    import shutil
    import subprocess
    import sys
    import tempfile
    import time
    import warnings

    import requests
    from urllib3.exceptions import InsecureRequestWarning

    warnings.simplefilter("ignore", InsecureRequestWarning)

    buckets_dir = tempfile.mkdtemp(prefix="hsync_bb_buckets_")
    state_dir = tempfile.mkdtemp(prefix="hsync_bb_state_")
    cert_dir = tmp_path_factory.mktemp("bbssl")
    cert_file, key_file = _self_signed_cert(cert_dir)
    port = _free_port()

    env = _server_env(buckets_dir, state_dir)

    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "hsync_server",
            "--port",
            str(port),
            "--ssl",
            "--ssl-cert",
            cert_file,
            "--ssl-key",
            key_file,
            "--log-level",
            "warning",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    base_url = f"https://127.0.0.1:{port}"
    LIVE_SERVER_BUCKETS_DIRS[base_url] = buckets_dir

    try:
        deadline = time.monotonic() + 30
        last_exc = None
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(
                    f"hsync-server subprocess exited early with code {proc.returncode}"
                )
            try:
                if requests.get(f"{base_url}/health", timeout=1.0, verify=False).status_code == 200:
                    break
            except (
                ConnectionError,
                ConnectionRefusedError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
            ) as exc:
                last_exc = exc
            time.sleep(0.15)
        else:
            raise RuntimeError(f"hsync-server did not become healthy: {last_exc}")

        yield base_url, BB_API_KEY
    finally:
        LIVE_SERVER_BUCKETS_DIRS.pop(base_url, None)
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        shutil.rmtree(buckets_dir, ignore_errors=True)
        shutil.rmtree(state_dir, ignore_errors=True)


class _RestartableServer:
    """A real hsync-server subprocess that can be stopped and restarted.

    The buckets dir, state dir and TLS material are created once per server and
    reused across restarts so bucket data and the account store persist,
    exactly like a real deployment whose server process is restarted. Exposes
    ``base_url`` / ``api_key`` / ``restart()`` / ``stop()`` / ``suspend()`` /
    ``kill()``.
    """

    def __init__(
        self,
        base_url: str,
        port: int,
        buckets_dir: str,
        state_dir: str,
        cert_file: str,
        key_file: str,
    ):
        self.base_url = base_url
        self.api_key = BB_API_KEY
        self._port = port
        self._buckets_dir = buckets_dir
        self._state_dir = state_dir
        self._cert_file = cert_file
        self._key_file = key_file
        self._proc = _start_server_proc(port, buckets_dir, state_dir, cert_file, key_file)
        _wait_for_server_ready_https(base_url, self._proc)

    def restart(self) -> None:
        """Stop the current server and start a fresh one on the same state."""
        _stop_proc(self._proc)
        self._proc = _start_server_proc(
            self._port, self._buckets_dir, self._state_dir, self._cert_file, self._key_file
        )
        _wait_for_server_ready_https(self.base_url, self._proc)

    def stop(self) -> None:
        _stop_proc(self._proc)

    def suspend(self) -> None:
        """Freeze the server: connections still open but no request is answered."""
        self._proc.send_signal(signal.SIGSTOP)

    def kill(self) -> None:
        """End the server at once, also while suspended."""
        self._proc.kill()
        self._proc.wait(timeout=10)


@pytest.fixture
def restartable_live_server(tmp_path):
    """A function-scoped, restartable real hsync-server over loopback HTTPS.

    Yields a :class:`_RestartableServer` whose state (buckets dir + TLS cert)
    survives calls to ``restart()``, so a test can simulate a server outage and
    prove the client reconnects and re-converges.
    """
    import shutil
    import tempfile

    buckets_dir = tempfile.mkdtemp(prefix="hsync_bb_buckets_")
    state_dir = tempfile.mkdtemp(prefix="hsync_bb_state_")
    cert_dir = tmp_path / "bbssl"
    cert_dir.mkdir()
    cert_file, key_file = _self_signed_cert(cert_dir)
    port = _free_port()
    server = _RestartableServer(
        f"https://127.0.0.1:{port}",
        port,
        buckets_dir,
        state_dir,
        str(cert_file),
        str(key_file),
    )
    try:
        yield server
    finally:
        server.stop()
        shutil.rmtree(buckets_dir, ignore_errors=True)
        shutil.rmtree(state_dir, ignore_errors=True)


def _stop_proc(proc) -> None:
    """Terminate and reap a server subprocess, killing if needed."""
    import subprocess

    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def _start_server_proc(port: int, buckets_dir: str, state_dir: str, cert_file: str, key_file: str):
    """Start a real hsync-server over loopback HTTPS with a scrubbed, isolated env.

    The env is scrubbed of every pre-existing ``HSYNC_*`` variable and pointed
    at isolated buckets/state dirs (see :func:`_server_env`). The caller owns
    termination via :func:`_stop_proc`.
    """
    import subprocess
    import sys

    env = _server_env(buckets_dir, state_dir)
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "hsync_server",
            "--port",
            str(port),
            "--ssl",
            "--ssl-cert",
            cert_file,
            "--ssl-key",
            key_file,
            "--log-level",
            "warning",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _wait_for_server_ready_https(base_url: str, proc, timeout: float = 30.0) -> None:
    """Poll the server's ``/health`` endpoint until it responds 200."""
    import time
    import warnings

    import requests
    from urllib3.exceptions import InsecureRequestWarning

    warnings.simplefilter("ignore", InsecureRequestWarning)

    deadline = time.monotonic() + timeout
    last_exc = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"hsync-server subprocess exited early with code {proc.returncode}")
        try:
            if requests.get(f"{base_url}/health", timeout=1.0, verify=False).status_code == 200:
                return
        except (
            ConnectionError,
            ConnectionRefusedError,
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as exc:
            last_exc = exc
        time.sleep(0.15)
    raise RuntimeError(f"hsync-server did not become healthy: {last_exc}")


@pytest.fixture
def bb_bucket(live_server) -> Generator[str]:
    """Create a uniquely-named bucket on the live server for one test; delete it
    afterwards so the module-scoped server never accumulates stale buckets."""
    import uuid

    import requests

    base, api_key = live_server
    name = f"bb-{uuid.uuid4().hex[:10]}"
    r = requests.post(
        f"{base}/api/v1/buckets",
        params={"bucket": name},
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=15.0,
        verify=False,
    )
    assert r.status_code == 201, r.text
    yield name
    requests.delete(
        f"{base}/api/v1/buckets/{name}",
        headers={"Authorization": f"Bearer {api_key}"},
        timeout=15.0,
        verify=False,
    )


@pytest.fixture
def bb_server_upload(live_server):
    """Upload a file to the live server over HTTPS (black-box setup helper)."""
    import requests

    base, api_key = live_server

    def _upload(
        bucket: str,
        filename: str,
        content: bytes,
        cid: str = BB_CLIENT_CID,
        vclock: str = "",
        version_id: str = "",
    ) -> None:
        r = requests.post(
            f"{base}/api/v1/buckets/{bucket}/files",
            data=_upload_form_fields(content, cid=cid, vclock=vclock, version_id=version_id),
            files={"file": (filename, content, "application/octet-stream")},
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=30.0,
            verify=False,
        )
        assert r.status_code == 201, f"server upload failed: {r.status_code} {r.text}"

    return _upload


@pytest.fixture
def bb_server_files(live_server):
    """List files on the live server for a bucket, returning a set of names."""
    import requests

    base, api_key = live_server

    def _list(bucket: str) -> set[str]:
        r = requests.get(
            f"{base}/api/v1/buckets/{bucket}/files",
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=15.0,
            verify=False,
        )
        assert r.status_code == 200, r.text
        return {f["filepath"] for f in r.json()}

    return _list


@pytest.fixture
def bb_server_download(live_server):
    """Download a file's content from the live server via the public REST API."""
    import requests

    base, api_key = live_server

    def _download(bucket: str, filename: str) -> bytes:
        r = requests.get(
            f"{base}/api/v1/buckets/{bucket}/files/download",
            params={"filename": filename, "cid": BB_CLIENT_CID},
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=15.0,
            verify=False,
        )
        assert r.status_code == 200, f"Server download failed: {r.status_code} {r.text}"
        return response_body(r)

    return _download


@pytest.fixture
def drop_the_trees_of_a_passed_case(request, tmp_path: Path):
    """Free a passed case's trees as soon as it ends (stress plan §7).

    A stress case writes its generated trees, the client's state and its
    isolation directory under ``tmp_path``; pytest keeps them all until the
    session ends, so a full run piled up several GB and failed its last cases
    on a per-user ``/tmp`` quota. A failed case keeps its trees for
    inspection. Server-side buckets are removed by ``bb_bucket``. The stress
    modules opt in with ``pytest.mark.usefixtures``.
    """
    yield
    report = getattr(request.node, "rep_call", None)
    if report is None or not report.passed:
        return
    for tree in (tmp_path, tmp_path.parent / f"{tmp_path.name}-isolation"):
        shutil.rmtree(tree, ignore_errors=True)


@pytest.fixture
def local_dir(tmp_path):
    """A temp directory used as the client's local sync path."""
    d = tmp_path / "local"
    d.mkdir()
    return str(d)


def _watch_client_log_tail(log_path: str, limit: int = 8192) -> str:
    """Return the last ``limit`` bytes of a watch client's stderr log."""
    try:
        with open(log_path, "rb") as f:
            f.seek(0, 2)  # SEEK_END
            size = f.tell()
            f.seek(max(0, size - limit))
            return f.read().decode("utf-8", errors="replace")
    except OSError:
        return "<client log unavailable>"


def _wait_for(
    predicate,
    timeout: float = 30.0,
    interval: float = 0.3,
    ignore: tuple[type[BaseException], ...] = (),
) -> bool:
    """Poll *predicate* until it returns truthy, or return False on timeout.

    ``ignore`` lists exception types that mean "not yet" rather than "failed":
    a predicate that observes the system *mid-transition* must keep polling
    within its own timeout instead of aborting the test. The motivating case is
    a download racing the upload that replaces the file it reads — the server
    stats a file and then streams it, so a concurrent replace makes
    ``Content-Length`` and the bytes sent disagree and the client sees a
    truncated response (``IncompleteRead``). The client retries such a GET, so a
    black-box poll must treat it the same way; the final assertion still fails
    with its diagnostic when the timeout expires. An empty tuple (the default)
    lets every exception propagate, preserving the original behaviour.
    """
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except ignore:
            pass
        time.sleep(interval)
    return False


def _ready_path(local_dir: str) -> str:
    """Compute the ready-file path from the local dir (same tmp_path root)."""
    return str(Path(local_dir).parent / "client.ready")


def _wait_for_watcher_pipeline(
    bucket: str, local_dir: str, server_files, log_tail: str = ""
) -> None:
    """Prove the local→server watcher pipeline before the real writes.

    The inotify watch registration is asynchronous relative to
    ``observer.start()``: a file written right after the ``[READY]`` log
    line can race the kernel watch and be silently lost (no event, no
    upload). This barrier repeatedly writes a *distinct* probe file and
    waits for it to appear in the server listing; a lost event simply means
    the next probe is tried. When a probe arrives, the pipeline is warm and
    the subsequent real writes are delivered. The probes are removed once
    the barrier is crossed.
    """
    probes: list[Path] = []
    for attempt in range(1, 11):
        name = f"watcher-probe-{attempt}.txt"
        probe = Path(local_dir) / name
        probe.write_bytes(f"probe-{attempt}\n".encode())
        probes.append(probe)
        if _wait_for(lambda name=name: name in server_files(bucket), timeout=15):
            for p in probes:
                p.unlink()
            return
    last = Path(local_dir) / "watcher-probe-final.txt"
    last.write_bytes(b"probe-final\n")
    probes.append(last)
    if _wait_for(lambda: "watcher-probe-final.txt" in server_files(bucket), timeout=15):
        for p in probes:
            p.unlink()
        return
    for p in probes:
        p.unlink()
    tail = f"\n--- client log tail ---\n{log_tail}" if log_tail else ""
    raise AssertionError(
        "watcher pipeline never delivered a probe file "
        f"(server files: {sorted(server_files(bucket))}){tail}"
    )


def _start_watch_client(
    base_url: str,
    api_key: str,
    bucket: str,
    local_path: str,
    ready_file: str,
    locks_dir: str,
    log_path: str | None = None,
    *extra: str,
) -> "subprocess.Popen":
    """Start the real client in continuous mode as a subprocess (shared harness).

    The env is scrubbed of every pre-existing ``HSYNC_*`` variable so the
    developer's own configuration can never leak into the run; the instance-
    lock dir is per-test so lock files never land in the real
    state directory. The caller receives the :class:`subprocess.Popen`
    handle and must terminate it.

    ``log_path`` (optional) directs stderr to a temp file instead of
    ``DEVNULL`` so its tail can be included in failure reports — the log must
    never go to a pipe that would block the subprocess once full.
    """
    import os
    import subprocess
    import sys

    env = {k: v for k, v in os.environ.items() if not k.startswith("HSYNC_")}
    env.update(
        {
            "HSYNC_API_KEY": api_key,
            "HSYNC_READY_FILE": ready_file,
            "HSYNC_LOCKS_DIR": locks_dir,
            "HSYNC_STATE_DIR": str(Path(local_path).parent / "hsync_state"),
        }
    )
    args = [
        sys.executable,
        "-m",
        "hsync_client",
        "server",
        "-b",
        bucket,
        *bb_server_cli_args(base_url),
        "-p",
        local_path,
        "--allow-deletions",
        "--insecure",
        "--min-free-disk-space",
        "0",
        *extra,
    ]
    stderr_file = open(log_path, "wb") if log_path else None
    try:
        return subprocess.Popen(
            args,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=stderr_file if stderr_file is not None else subprocess.DEVNULL,
        )
    finally:
        if stderr_file is not None:
            stderr_file.close()


@pytest.fixture
def watch_sync(live_server, tmp_path):
    """Return a callable that starts the client in continuous mode as a subprocess.

    The caller receives the :class:`subprocess.Popen` handle and must terminate
    it. Continuous mode blocks forever, so it cannot be driven through CliRunner.
    """
    base_url, api_key = live_server

    def _start(bucket: str, local_path: str, *extra: str) -> subprocess.Popen:
        # Ready file goes into tmp_path (NOT local_path) so it never
        # contaminates the synced directory. pytest destroys tmp_path
        # after the test, and atexit cleans it up on normal shutdown.
        return _start_watch_client(
            base_url,
            api_key,
            bucket,
            local_path,
            str(tmp_path / "client.ready"),
            str(tmp_path / "locks"),
            str(tmp_path / "client.log"),
            *extra,
        )

    return _start


@pytest.fixture
def watch_sync_restartable(restartable_live_server, tmp_path):
    """Like [watch_sync] but drives the client against the restartable server."""

    def _start(bucket: str, local_path: str, *extra: str) -> subprocess.Popen:
        return _start_watch_client(
            restartable_live_server.base_url,
            restartable_live_server.api_key,
            bucket,
            local_path,
            str(tmp_path / "client.ready"),
            str(tmp_path / "locks"),
            str(tmp_path / "client.log"),
            *extra,
        )

    return _start


@pytest.fixture
def bb_restartable_bucket(restartable_live_server) -> Generator[str]:
    """Create a uniquely-named bucket on the restartable server; delete it after."""
    import uuid

    import requests

    base = restartable_live_server.base_url
    headers = {"Authorization": f"Bearer {restartable_live_server.api_key}"}
    name = f"bb-rs-{uuid.uuid4().hex[:8]}"
    r = requests.post(
        f"{base}/api/v1/buckets",
        params={"bucket": name},
        headers=headers,
        timeout=15.0,
        verify=False,
    )
    assert r.status_code == 201, r.text
    yield name
    requests.delete(
        f"{base}/api/v1/buckets/{name}",
        headers=headers,
        timeout=15.0,
        verify=False,
    )


@pytest.fixture
def bb_restartable_server_files(restartable_live_server):
    """List files on the restartable server for a bucket, returning a set of names."""
    import requests

    base = restartable_live_server.base_url
    headers = {"Authorization": f"Bearer {restartable_live_server.api_key}"}

    def _list(bucket: str) -> set[str]:
        r = requests.get(
            f"{base}/api/v1/buckets/{bucket}/files",
            headers=headers,
            timeout=15.0,
            verify=False,
        )
        assert r.status_code == 200, r.text
        return {f["filepath"] for f in r.json()}

    return _list


def _make_once_runner(live_server, *, safety_flags: tuple[str, ...]):
    """Build the shared one-shot subprocess runner used by both fixtures.

    The real client runs as ``python -m hsync_client``: the test never touches
    the in-process settings cache or process-wide globals. The API key is
    injected through ``HSYNC_API_KEY`` so it never appears on the command line;
    ``--insecure`` (supplied by the caller's flags) skips the self-signed cert
    over loopback HTTPS.
    """
    base_url, api_key = live_server

    def _run(bucket: str, local_path: str, *extra: str) -> ClientCliResult:
        env = dict(os.environ)
        env["HSYNC_API_KEY"] = api_key
        args = [
            "server",
            "-b",
            bucket,
            *bb_server_cli_args(base_url),
            "-p",
            local_path,
            "--once",
            *safety_flags,
            *extra,
        ]
        result = run_client_cli(args, env=env)
        if result.output:
            print(f"--- hsync-client output ---\n{result.output}")
        return result

    return _run


@pytest.fixture
def run_sync_once(live_server):
    """Return a callable that runs a one-shot client sync via the public CLI.

    Adds the standard sync safety/cleanup flags
    (``--allow-deletions --insecure --min-free-disk-space 0``).
    """
    return _make_once_runner(
        live_server,
        safety_flags=("--allow-deletions", "--insecure", "--min-free-disk-space", "0"),
    )


@pytest.fixture
def run_cli(live_server):
    """Like [run_sync_once] but adds no safety/cleanup flags of its own.

    Used by safety-guard tests that need to control ``--allow-deletions`` /
    ``--min-free-disk-space`` / ``--sync-direction`` precisely.
    """
    return _make_once_runner(live_server, safety_flags=("--insecure",))


@pytest.fixture(autouse=True)
def _reset_p2p_sessions():
    """Sessions, cached credentials and authentication back-off are per test."""
    from hsync_client.p2p import peer_session
    from hsync_client.p2p.admission import auth_backoff

    yield
    peer_session.authority.clear()
    peer_session.authority.set_state_provider(None)
    peer_session._cache.clear()
    auth_backoff.clear()
