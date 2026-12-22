"""Retry deadlines and shutdown should not depend on the idle polling tick."""

from pathlib import Path
from types import SimpleNamespace
import threading

import pytest

from src.data_gateway import scans
from src.data_gateway.config import Config


@pytest.mark.parametrize("partial", [True, False])
def test_retry_wakes_on_symbol_deadline_after_an_early_notification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, partial: bool
) -> None:
    now = 0.0
    monkeypatch.setattr(scans, "time", SimpleNamespace(monotonic=lambda: now))
    config = Config(cache_dir=tmp_path, scan_spacing=0.125)
    retried = threading.Event()
    calls: list[tuple[float, list[str]]] = []

    def bars(codes: list[str], **params: object) -> dict:
        calls.append((now, codes))
        if len(calls) == 1:
            data: dict[str, object] = (
                {"_provenance": {"MSFT.US": {}}} if partial else {}
            )
            return {"ok": partial, "data": data, "retry_after_seconds": 0.25}
        retried.set()
        return {"ok": True, "data": {"_provenance": {code: {} for code in codes}}}

    queue = scans.ScanQueue(SimpleNamespace(config=config, bars=bars))
    wait = queue.condition.wait

    def advance(timeout: float | None = None) -> bool:
        nonlocal now
        if len(calls) == 1 and timeout is not None:
            # A partial batch waits only scan_spacing. A fully unavailable batch
            # can also wake early when a subscriber notifies the condition.
            now += min(timeout, 0.125) if now == 0 else timeout
            return False
        return wait(timeout)

    monkeypatch.setattr(queue.condition, "wait", advance)
    try:
        symbols = ["AAPL.US", "MSFT.US"]
        queue.create(symbols, start_date="2026-01-01", end_date="2026-01-03")
        assert retried.wait(3)
        assert calls == [(0.0, symbols), (0.25, ["AAPL.US"] if partial else symbols)]
    finally:
        queue.close()


def test_close_during_acquisition_does_not_enter_another_backoff(
    tmp_path: Path,
) -> None:
    started = threading.Event()
    config = Config(cache_dir=tmp_path, request_timeout=0.1)

    def bars(**params: object) -> dict:
        with queue.condition:
            started.set()
            queue.condition.wait_for(lambda: queue.closed, timeout=3)
        return {"ok": False, "retry_after_seconds": 30}

    queue = scans.ScanQueue(SimpleNamespace(config=config, bars=bars))
    try:
        queue.create(["AAPL.US"], start_date="2026-01-01", end_date="2026-01-03")
        assert started.wait(3)
        queue.close()
        assert not queue.thread.is_alive()
        assert queue.status() == []
    finally:
        # A second notification frees a regressed worker stuck in backoff.
        if queue.thread.is_alive():
            queue.close()
