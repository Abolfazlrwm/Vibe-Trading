"""Desk evidence and usage updates must publish a complete, closed file."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from evals.desk_ab import snapshot
from tests.module_os_helpers import patch_module_os


def test_publish_closes_staged_file_before_replace(tmp_path: Path, monkeypatch) -> None:
    target = tmp_path / "state.json"
    target.write_text("{}", encoding="utf-8")
    opened = []

    def temporary_file(**kwargs):
        file = original(**kwargs)
        opened.append(file)
        return file

    def replace(source: Path, destination: Path) -> None:
        assert opened[-1].closed
        assert source.parent == destination.parent
        assert snapshot._read(destination) == {}
        source.replace(destination)

    original = snapshot.tempfile.NamedTemporaryFile
    monkeypatch.setattr(
        snapshot, "tempfile", SimpleNamespace(NamedTemporaryFile=temporary_file)
    )
    patch_module_os(monkeypatch, snapshot, replace=replace)
    snapshot._write(target, {"report": "résumé"})
    assert snapshot._read(target) == {"report": "résumé"}
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.parametrize("operation", ["fsync", "replace"])
def test_failed_publication_preserves_previous_snapshot(
    tmp_path: Path, monkeypatch, operation: str
) -> None:
    target = tmp_path / "state.json"
    target.write_text('{"revision": 1}', encoding="utf-8")

    def fail(*args) -> None:
        raise OSError("publication failed")

    patch_module_os(monkeypatch, snapshot, **{operation: fail})
    with pytest.raises(OSError, match="publication failed"):
        snapshot._write(target, {"revision": 2})
    assert snapshot._read(target) == {"revision": 1}
    assert list(tmp_path.iterdir()) == [target]
