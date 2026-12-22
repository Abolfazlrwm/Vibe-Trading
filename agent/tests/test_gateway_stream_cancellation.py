"""A completed read must not swallow a concurrent stream cancellation."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.data_gateway import transport
from src.data_gateway.config import Config
from src.data_gateway.streams import Listener, StreamHub, Topic, okx_feed


def test_last_listener_can_leave_as_rest_snapshot_finishes(tmp_path: Path) -> None:
    async def run() -> None:
        connected = asyncio.Event()
        ready = asyncio.Event()
        stopped = asyncio.Event()

        async def socket(topic: Topic, publish: Any) -> None:
            connected.set()
            try:
                await asyncio.Future()
            finally:
                stopped.set()

        async def snapshot(topic: Topic) -> dict:
            await connected.wait()
            # Wake the last subscriber just as the read returns. On Python 3.11
            # wait_for may return a completed child instead of cancelling.
            ready.set()
            return {"ok": True, "gateway": {"transport": "rest_poll"}}

        hub = StreamHub(SimpleNamespace(config=Config(tmp_path)), socket, snapshot)
        listener = hub.subscribe([Topic.parse("crypto:BTC-USDT")])
        async with asyncio.timeout(2):
            await ready.wait()
            await hub.unsubscribe(listener)
        assert stopped.is_set()
        assert not hub.listeners and not hub.channels and not listener.pending

    asyncio.run(run())


def test_sse_read_timeout_still_sends_a_heartbeat(tmp_path: Path) -> None:
    async def run() -> None:
        class Idle(Listener):
            async def take(self) -> list:
                raise TimeoutError

        async def connected() -> bool:
            return False

        hub = StreamHub(SimpleNamespace(config=Config(tmp_path)))
        listener = Idle(())
        hub.listeners.add(listener)
        stream = hub.events(listener, connected)
        try:
            assert (await anext(stream)).startswith("retry:")
            assert await anext(stream) == ": heartbeat\n\n"
        finally:
            await stream.aclose()
        assert listener not in hub.listeners

    asyncio.run(run())


async def _cancel_at_read_boundary(task: asyncio.Task, ready: asyncio.Event) -> None:
    try:
        async with asyncio.timeout(2):
            await ready.wait()
            task.cancel()
            await asyncio.wait({task})
        assert task.cancelled()
    finally:
        # Clean up even when a regression consumed the first cancellation.
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("after_ping", [False, True])
def test_completed_socket_read_does_not_restart_after_cancel(
    monkeypatch: pytest.MonkeyPatch, after_ping: bool
) -> None:
    from websockets.asyncio import client

    async def run() -> None:
        ready = asyncio.Event()
        sent = []

        async def send(message: str) -> None:
            sent.append(message)

        async def recv() -> str:
            if after_ping and "ping" not in sent:
                raise TimeoutError
            if ready.is_set():
                await asyncio.Future()
            ready.set()
            return "pong"

        @asynccontextmanager
        async def connect(*args: Any, **kwargs: Any) -> AsyncIterator[SimpleNamespace]:
            yield SimpleNamespace(send=send, recv=recv)

        monkeypatch.setattr(client, "connect", connect)
        monkeypatch.setattr(transport, "tls_context", lambda: None)
        task = asyncio.create_task(
            okx_feed(Topic.parse("crypto:BTC-USDT"), pytest.fail)
        )
        await _cancel_at_read_boundary(task, ready)
        assert ("ping" in sent) == after_ping

    asyncio.run(run())


def test_completed_sse_read_still_unsubscribes_on_cancel(tmp_path: Path) -> None:
    async def run() -> None:
        ready = asyncio.Event()

        class Reader(Listener):
            async def take(self) -> list:
                ready.set()
                return [{"id": 1, "event": "snapshot"}]

        async def connected() -> bool:
            return False

        hub = StreamHub(SimpleNamespace(config=Config(tmp_path)))
        listener = Reader(())
        hub.listeners.add(listener)

        async def consume() -> None:
            async for _ in hub.events(listener, connected):
                pass

        await _cancel_at_read_boundary(asyncio.create_task(consume()), ready)
        assert listener not in hub.listeners

    asyncio.run(run())
