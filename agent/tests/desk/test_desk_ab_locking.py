"""Offline process-ownership tests for the Desk A/B evaluator."""

import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from evals.desk_ab.archive import d1
from evals.desk_ab.locking import exclusive_lock
from evals.desk_ab.run_arms import UnsettledUsage, run_wave


def test_run_lock_blocks_a_second_process_only_while_held(tmp_path: Path) -> None:
    path = tmp_path / "run.lock"
    path.write_bytes(b"existing file")
    contender = """
from pathlib import Path
import sys
from evals.desk_ab.locking import exclusive_lock

try:
    with exclusive_lock(Path(sys.argv[1]), blocking=False):
        print("acquired")
except BlockingIOError:
    print("busy")
"""

    def try_lock() -> str:
        return subprocess.check_output(
            [sys.executable, "-c", contender, str(path)],
            cwd=Path(__file__).resolve().parents[2],
            text=True,
            timeout=15,
        ).strip()

    with exclusive_lock(path):
        assert try_lock() == "busy"
    assert try_lock() == "acquired"
    assert path.read_bytes() == b"existing file"


def test_busy_wave_does_not_reach_dispatch(tmp_path: Path) -> None:
    with exclusive_lock(tmp_path / "run.lock"), pytest.raises(BlockingIOError):
        run_wave(
            tmp_path,
            [{"id": "one", "wave": 1}],
            {1: 100},
            lambda *args: pytest.fail("dispatched a second owner"),
            provider="fixture",
            model="offline",
            currency="USD",
        )
    assert not (tmp_path / "state.json").exists()


def test_worker_recovery_refuses_a_busy_owner(tmp_path: Path) -> None:
    worker = tmp_path / "d1-example"
    worker.mkdir()
    with exclusive_lock(worker / "worker.lock"):
        with pytest.raises(UnsettledUsage, match="still active"):
            d1._recover_d1(
                SimpleNamespace(root=tmp_path), {"run_id": worker.name}, 0, None
            )


def test_exception_releases_the_lock(tmp_path: Path) -> None:
    path = tmp_path / "snapshot.lock"
    with pytest.raises(RuntimeError, match="interrupted"):
        with exclusive_lock(path):
            raise RuntimeError("interrupted")
    with exclusive_lock(path, blocking=False) as handle:
        assert not handle.closed


def test_windows_d1_refuses_before_reserving_usage(monkeypatch) -> None:
    monkeypatch.setattr(d1, "sys", SimpleNamespace(platform="win32"))
    with pytest.raises(ValueError, match="POSIX"):
        d1.run_d1(None, {}, "", None)
