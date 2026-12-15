"""A losing concurrent edit is moved aside, never destroyed."""

from pathlib import Path

from hsync_client.sync.arbitration import preserve_conflict_copy


def _copies(root: Path, stem: str) -> list[Path]:
    return list(root.glob(f"{stem}_conflicted_copy_*"))


def test_moves_the_losing_bytes_to_a_conflicted_copy(tmp_path):
    source = tmp_path / "incoming.txt"
    source.write_text("loser\n")
    dest = tmp_path / "target.txt"
    dest.write_text("winner\n")

    assert preserve_conflict_copy(str(source), str(dest), "PeerA", side="incoming") is True

    assert not source.exists()
    copies = _copies(tmp_path, "target")
    assert len(copies) == 1
    assert copies[0].read_text() == "loser\n"
    assert dest.read_text() == "winner\n"


def test_ensure_parent_creates_the_conflict_directory(tmp_path):
    source = tmp_path / "incoming.txt"
    source.write_text("loser\n")
    dest = tmp_path / "nested" / "deeper" / "target.txt"

    assert (
        preserve_conflict_copy(str(source), str(dest), "PeerA", side="local", ensure_parent=True)
        is True
    )

    copies = _copies(dest.parent, "target")
    assert len(copies) == 1
    assert copies[0].read_text() == "loser\n"


def test_a_failed_move_keeps_the_source_and_reports_failure(tmp_path, monkeypatch):
    source = tmp_path / "incoming.txt"
    source.write_text("loser\n")
    dest = tmp_path / "target.txt"

    def _fail(*_args, **_kwargs):
        raise OSError("read-only")

    monkeypatch.setattr("hsync_client.sync.arbitration.os.replace", _fail)

    assert preserve_conflict_copy(str(source), str(dest), "PeerA", side="incoming") is False
    assert source.read_text() == "loser\n"
    assert _copies(tmp_path, "target") == []
