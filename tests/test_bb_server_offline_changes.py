# SPDX-License-Identifier: BSD-3-Clause
# Copyright (c) 2025 Alberto Basso

"""Black-box tests for offline bucket modifications (server mode).

Verifies the three scenarios from the resilience analysis:

* **S1** — the client loses its WebSocket connection to the server (server
  stopped) while the local bucket is modified (create/modify/delete files and
  directories). On reconnect a full sync must reconcile every change.
* **S2** — the ``hsync`` client process is killed (SIGKILL) while the local
  bucket is modified. On restart a full sync must reconcile every change,
  **including deletions** — the critical case: a file uploaded by the live
  watcher and then deleted while the process was dead must not be resurrected
  from the server.
* **S3** — an upload is cut off by the server's or the client's death. The edit
  must reach the server later, never be replaced by the version it was made from.

Drives the real client/server through their public surfaces only (REST + the
documented continuous-mode CLI, the default). No internal module is imported.

Requires ``HSYNC_BB_SERVER=1`` to run.
"""

import os
import subprocess
import time
from pathlib import Path

import pytest

from tests.conftest import (
    BB_CLIENT_CID,
    _ready_path,
    _wait_for,
    _wait_for_watcher_pipeline,
)
from tests.p2p_helpers import (
    _terminate,
    _wait_for_client_ready,
    _wait_for_file_gone,
    response_body,
)

_BB_SERVER_ENABLED = os.environ.get("HSYNC_BB_SERVER") == "1"
_BB_SERVER_REASON = "Black-box server-mode tests require HSYNC_BB_SERVER=1"

pytestmark = pytest.mark.skipif(not _BB_SERVER_ENABLED, reason=_BB_SERVER_REASON)


def _client_log_path(local_dir: str) -> str:
    return str(Path(local_dir).parent / "client.log")


def _full_log(local_dir: str, limit: int = 60000) -> str:
    """Return the full client log (large limit) for failure reports."""
    try:
        with open(_client_log_path(local_dir), "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - limit))
            return f.read().decode("utf-8", errors="replace")
    except OSError:
        return "<client log unavailable>"


def _wait_for_log_text(local_dir: str, text: str, timeout: float = 30.0) -> bool:
    """Poll the client log until *text* appears.

    The ready-file only signals that the initial full sync completed; the
    filesystem watcher becomes active a moment later (inside the remote/lan
    event loop). The ``[READY]`` log marker is the observable readiness
    threshold for local writes: "watcher active + event channel up". Waiting
    for it here eliminates the race where a test writes a local file while
    the inotify watch is not yet registered (the event is then lost and the
    file never reaches the server).
    """
    return _wait_for(lambda: text in _full_log(local_dir), timeout=timeout)


def _kill(proc: subprocess.Popen) -> None:
    """SIGKILL the client subprocess and reap it (simulates a hard crash)."""
    proc.kill()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass
    if proc.stdout:
        proc.stdout.close()


# =============================================================================
# S1 — client disconnected (process alive), bucket modified locally
# =============================================================================


class TestOfflineChangesServerDisconnect:
    def test_local_changes_during_server_outage_reconcile(
        self,
        restartable_live_server,
        bb_restartable_bucket,
        local_dir,
        watch_sync_restartable,
        bb_restartable_server_files,
    ):
        """While the server is down (WS disconnected, watcher stopped) the user
        creates, modifies and deletes files and a directory locally. After the
        server restarts the client reconnects and a full sync reconciles every
        change: the new file appears, the modified file's new content is on the
        server, the deleted file is gone, and the new directory's file appears.
        """
        # ``--interval 20`` keeps the periodic full resync as a safety net: the
        # reconnect sync can race with the local modifications (its
        # ``get_files_local`` may snapshot the pre-modify tree while
        # ``get_files_remote`` retries bridge the server restart), so a created
        # file may only be uploaded by the next periodic cycle. The
        # offline-deletion minting is race-free (it checks the live
        # ``existing_keys`` snapshot, not the stale listing). ``--log-file``
        # redirects loguru to a file for failure reports.
        # Given a continuous client serving the restartable bucket into local_dir
        log_path = _client_log_path(local_dir)
        proc = watch_sync_restartable(
            bb_restartable_bucket, local_dir, "--interval", "20", "--log-file", log_path
        )
        try:
            # Given the client and its watcher are ready
            assert _wait_for_client_ready(proc, _ready_path(local_dir)), (
                f"watch mode did not become ready\n--- client log tail ---\n{_full_log(local_dir)}"
            )
            # Watcher readiness (see _wait_for_log_text above): local writes
            # must not race the inotify watch registration.
            assert _wait_for_log_text(local_dir, "[READY]"), (
                f"watcher did not become ready\n--- client log tail ---\n{_full_log(local_dir)}"
            )
            _wait_for_watcher_pipeline(
                bb_restartable_bucket,
                local_dir,
                bb_restartable_server_files,
                log_tail=_full_log(local_dir),
            )

            # Given baseline files the client uploaded to the server
            # Baseline: a synced file the client uploaded (merge base recorded).
            (Path(local_dir) / "keep.txt").write_bytes(b"keep\n")
            (Path(local_dir) / "delete_me.txt").write_bytes(b"delete\n")
            (Path(local_dir) / "modify_me.txt").write_bytes(b"v1\n")
            assert _wait_for(
                lambda: {
                    "keep.txt",
                    "delete_me.txt",
                    "modify_me.txt",
                }.issubset(bb_restartable_server_files(bb_restartable_bucket)),
                timeout=40,
            ), "baseline files did not reach the server"

            # --- outage: stop the server (client WS drops, watcher stops) ---
            # When the server is stopped while the client is running
            restartable_live_server.stop()

            # When the bucket is modified locally while disconnected
            # Local modifications while disconnected (watcher is stopped).
            (Path(local_dir) / "created.txt").write_bytes(b"new\n")
            (Path(local_dir) / "modify_me.txt").write_bytes(b"v2\n")
            (Path(local_dir) / "delete_me.txt").unlink()
            new_dir = Path(local_dir) / "newdir"
            new_dir.mkdir()
            (new_dir / "inside.txt").write_bytes(b"inside\n")

            # --- restore the server; the client reconnects and reconciles ---
            # When the server is restored and the client reconnects
            restartable_live_server.restart()

            # Then the file created during the outage is uploaded after reconnect
            files = bb_restartable_server_files
            assert _wait_for(lambda: "created.txt" in files(bb_restartable_bucket), timeout=60), (
                "file created during the outage was not uploaded after reconnect\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
            # Then the directory created during the outage is uploaded
            assert _wait_for(
                lambda: "newdir/inside.txt" in files(bb_restartable_bucket), timeout=60
            ), "directory created during the outage was not uploaded after reconnect"
            # Then the file deleted during the outage is not resurrected
            assert _wait_for(
                lambda: "delete_me.txt" not in files(bb_restartable_bucket), timeout=60
            ), (
                "file deleted during the outage was resurrected after reconnect\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
            # The modified file must carry the new content.

            # Then the file modified during the outage converges to v2
            base = restartable_live_server.base_url
            headers = {"Authorization": f"Bearer {restartable_live_server.api_key}"}
            assert _wait_for(
                lambda: (
                    _server_file_bytes(base, bb_restartable_bucket, "modify_me.txt", headers)
                    == b"v2\n"
                ),
                timeout=60,
            ), "file modified during the outage did not converge to v2"
            # Then the client survived the outage and reconnect
            assert proc.poll() is None, "client crashed during the outage/reconnect"
        finally:
            _terminate(proc)


# =============================================================================
# S2 — client process killed, bucket modified locally
# =============================================================================


class TestOfflineChangesClientKill:
    def test_create_and_modify_during_kill_reconcile(
        self,
        live_server,
        bb_bucket,
        local_dir,
        watch_sync,
        bb_server_files,
    ):
        """After the client is SIGKILLed, files created and modified locally are
        reconciled on restart: a brand-new file is uploaded and a modified file
        converges to its new content."""
        # interval=3600 disables the periodic resync during the test so the
        # only reconcile is the initial full sync on restart (deterministic).
        # Given a continuous client (periodic resync disabled) syncing the bucket
        log_path = _client_log_path(local_dir)
        proc = watch_sync(bb_bucket, local_dir, "--interval", "3600", "--log-file", log_path)
        try:
            # Given the client and watcher are ready
            assert _wait_for_client_ready(proc, _ready_path(local_dir)), (
                f"watch mode did not become ready\n--- client log tail ---\n{_full_log(local_dir)}"
            )
            assert _wait_for_log_text(local_dir, "[READY]"), (
                f"watcher did not become ready\n--- client log tail ---\n{_full_log(local_dir)}"
            )
            _wait_for_watcher_pipeline(
                bb_bucket, local_dir, bb_server_files, log_tail=_full_log(local_dir)
            )
            # Given a baseline file the client uploaded to the server
            (Path(local_dir) / "modify_me.txt").write_bytes(b"v1\n")
            assert _wait_for(lambda: "modify_me.txt" in bb_server_files(bb_bucket), timeout=40), (
                "baseline file did not reach the server"
            )
        finally:
            # When the client is SIGKILLed (hard crash)
            _kill(proc)

        # When the bucket is modified and a file created while the process is dead
        # --- process dead: modify + create locally ---
        (Path(local_dir) / "modify_me.txt").write_bytes(b"v2-killed\n")
        (Path(local_dir) / "created_while_dead.txt").write_bytes(b"born offline\n")

        # When the client is restarted on the same directory
        # --- restart the client on the same directory ---
        proc2 = watch_sync(bb_bucket, local_dir, "--interval", "3600")
        try:
            # Then the restarted client is ready
            assert _wait_for_client_ready(proc2, _ready_path(local_dir)), (
                "restarted client did not become ready\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
            # Then the file created while the client was dead is uploaded on restart
            assert _wait_for(
                lambda: "created_while_dead.txt" in bb_server_files(bb_bucket), timeout=60
            ), (
                "file created while the client was dead was not uploaded on restart\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
            # Then the file modified while the client was dead converges to v2-killed
            base, api_key = live_server
            headers = {"Authorization": f"Bearer {api_key}"}
            assert _wait_for(
                lambda: (
                    _server_file_bytes(base, bb_bucket, "modify_me.txt", headers) == b"v2-killed\n"
                ),
                timeout=60,
            ), (
                "file modified while the client was dead did not converge\n"
                f"actual={_server_file_bytes(base, bb_bucket, 'modify_me.txt', headers)!r}\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
        finally:
            _terminate(proc2)

    @pytest.mark.flaky(reruns=3, reruns_delay=5)
    def test_delete_during_kill_is_not_resurrected(
        self,
        live_server,
        bb_bucket,
        local_dir,
        watch_sync,
        bb_server_files,
    ):
        """Regression for the delete-while-dead resurrection bug (G3).

        A file uploaded by the live watcher has its merge base recorded only in
        memory (persisted at the end of a sync cycle). If the process is killed
        before that flush and the file is then deleted locally, on restart the
        merge base is gone, no offline-deletion tombstone is minted, and the
        server copy is downloaded back — the deletion is silently undone.

        The fix persists the merge base durably on real-time transfers, so the
        offline-deletion minting on restart detects the deletion and removes the
        server copy (``delete_remote``) instead of resurrecting it.
        """
        # interval=3600 guarantees no periodic flush between the watcher upload
        # and the kill, making the resurrection deterministic before the fix.
        # --verbose enables the DEBUG-level durable-persistence marker
        # ("Merge base persisted for ...") that this test waits for before the
        # SIGKILL: the file can appear in the server listing a moment before the
        # client finishes flushing the merge base, and killing in that window
        # loses the base and makes the deletion resurrect on restart.
        # Given a continuous verbose client (periodic resync disabled)
        log_path = _client_log_path(local_dir)
        kill_me_path = str(Path(local_dir) / "kill_me.txt")
        proc = watch_sync(
            bb_bucket, local_dir, "--interval", "3600", "--log-file", log_path, "--verbose"
        )
        try:
            # Given the client and watcher are ready
            assert _wait_for_client_ready(proc, _ready_path(local_dir)), (
                f"watch mode did not become ready\n--- client log tail ---\n{_full_log(local_dir)}"
            )
            assert _wait_for_log_text(local_dir, "[READY]"), (
                f"watcher did not become ready\n--- client log tail ---\n{_full_log(local_dir)}"
            )
            _wait_for_watcher_pipeline(
                bb_bucket, local_dir, bb_server_files, log_tail=_full_log(local_dir)
            )
            # Given files that stay, so removing the tracked file under test
            # does not leave the folder looking like an unmounted drive (which
            # the outgoing mass-deletion guard must refuse to propagate).
            for name in ("stay-1.txt", "stay-2.txt", "stay-3.txt", "stay-4.txt"):
                (Path(local_dir) / name).write_bytes(f"stay-{name}\n".encode())
            assert _wait_for(
                lambda: (
                    {"stay-1.txt", "stay-2.txt", "stay-3.txt", "stay-4.txt"}
                    <= bb_server_files(bb_bucket)
                ),
                timeout=40,
            ), "survivor files did not reach the server"
            # Given a local file the live watcher uploads to the server
            # File created locally and uploaded by the watcher (merge base only
            # in memory until a sync cycle flushes it).
            (Path(local_dir) / "kill_me.txt").write_bytes(b"kill\n")
            assert _wait_for(lambda: "kill_me.txt" in bb_server_files(bb_bucket), timeout=40), (
                "watcher-uploaded file did not reach the server"
            )
            # Given the merge base is durably persisted before the SIGKILL, so the
            # offline-deletion minting on restart has a base to mint from
            # Wait for the merge base to be durable before the SIGKILL, so the
            # offline-deletion minting on restart has a base to mint from.
            assert _wait_for_log_text(local_dir, f'Merge base persisted for "{kill_me_path}"'), (
                "merge base was not durably persisted before the kill\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
        finally:
            # When the client is SIGKILLed
            _kill(proc)

        # When the file is deleted locally while the process is dead
        # --- process dead: delete the file locally ---
        (Path(local_dir) / "kill_me.txt").unlink()

        # When the client is restarted on the same directory
        # --- restart the client on the same directory ---
        proc2 = watch_sync(bb_bucket, local_dir, "--interval", "3600")
        try:
            # Then the restarted client is ready
            assert _wait_for_client_ready(proc2, _ready_path(local_dir)), (
                "restarted client did not become ready\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
            # Then the deletion propagates to the server (no resurrection)
            # The deletion must propagate to the server (no resurrection).
            assert _wait_for(lambda: "kill_me.txt" not in bb_server_files(bb_bucket), timeout=60), (
                "file deleted while the client was dead was resurrected on restart\n"
                f"--- client log tail ---\n{_full_log(local_dir)}"
            )
            # Then the local file stays gone
            assert _wait_for_file_gone(str(Path(local_dir) / "kill_me.txt"), timeout=10)
        finally:
            _terminate(proc2)


# =============================================================================
# shared helpers
# =============================================================================


def _server_file_bytes(base_url: str, bucket: str, filename: str, headers: dict) -> bytes | None:
    """Download a file's current bytes from the server (black-box observation)."""
    import requests

    try:
        r = requests.get(
            f"{base_url}/api/v1/buckets/{bucket}/files/download",
            params={"filename": filename, "cid": BB_CLIENT_CID},
            headers=headers,
            timeout=15.0,
            verify=False,
        )
    except requests.RequestException:
        return None
    if r.status_code != 200:
        return None
    return response_body(r)


# =============================================================================
# S3 — an edit whose upload never completed
# =============================================================================


class TestInterruptedUpload:
    @pytest.mark.parametrize("client_killed", [False, True])
    def test_an_edit_whose_upload_failed_reaches_the_server(
        self,
        client_killed,
        restartable_live_server,
        bb_restartable_bucket,
        local_dir,
        watch_sync_restartable,
        bb_restartable_server_files,
    ):
        """Regression: the next sync replaced the edit with the server's old version."""
        bucket = bb_restartable_bucket
        args = ("--interval", "20", "--log-file", _client_log_path(local_dir))
        proc = watch_sync_restartable(bucket, local_dir, *args)
        try:
            assert _wait_for_client_ready(proc, _ready_path(local_dir)), _full_log(local_dir)
            assert _wait_for_log_text(local_dir, "[READY]"), _full_log(local_dir)
            _wait_for_watcher_pipeline(
                bucket, local_dir, bb_restartable_server_files, log_tail=_full_log(local_dir)
            )
            doc = Path(local_dir) / "doc.txt"
            doc.write_text("old version\n")
            headers = {"Authorization": f"Bearer {restartable_live_server.api_key}"}

            def on_server(content: str) -> bool:
                return "doc.txt" in bb_restartable_server_files(bucket) and (
                    _server_file_bytes(restartable_live_server.base_url, bucket, "doc.txt", headers)
                    == content.encode()
                )

            assert _wait_for(lambda: on_server("old version\n"), timeout=30), _full_log(local_dir)

            # The server hangs, so the upload of the edit starts and never ends.
            restartable_live_server.suspend()
            doc.write_text("my new edit\n")
            time.sleep(5)
            if client_killed:
                _kill(proc)
            restartable_live_server.kill()
            if not client_killed:
                assert _wait_for_log_text(local_dir, "Upload failed"), _full_log(local_dir)
            restartable_live_server.restart()
            if client_killed:
                Path(_ready_path(local_dir)).unlink(missing_ok=True)
                proc = watch_sync_restartable(bucket, local_dir, *args)

            assert _wait_for(lambda: on_server("my new edit\n"), timeout=60), _full_log(local_dir)
            assert doc.read_text() == "my new edit\n"
        finally:
            _terminate(proc)
