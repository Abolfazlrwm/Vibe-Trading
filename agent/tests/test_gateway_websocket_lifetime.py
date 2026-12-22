"""Model transports that keep the protocol after connection_lost on Windows."""

import asyncio
from unittest.mock import Mock

import pytest
from websockets.client import ClientProtocol
from websockets.uri import parse_uri

from src.data_gateway.websocket import PublicConnection


def test_closed_transport_drops_its_reference_to_the_client() -> None:
    async def run() -> None:
        client = PublicConnection(
            ClientProtocol(parse_uri("ws://localhost")), ping_interval=None
        )
        transport = Mock(spec=asyncio.Transport)
        transport.get_protocol.return_value = client
        client.connection_made(transport)
        transport.set_protocol.assert_not_called()

        client.connection_lost(None)
        await client.wait_closed()
        transport.set_protocol.assert_called_once()
        replacement = transport.set_protocol.call_args.args[0]
        assert isinstance(replacement, asyncio.Protocol)
        assert replacement is not client

    asyncio.run(run())


def test_closed_transport_can_refuse_protocol_changes() -> None:
    async def run() -> None:
        client = PublicConnection(
            ClientProtocol(parse_uri("ws://localhost")), ping_interval=None
        )
        transport = Mock(spec=asyncio.Transport)
        transport.get_protocol.return_value = client
        transport.set_protocol.side_effect = RuntimeError("already closed")
        client.connection_made(transport)
        client.connection_lost(None)
        await client.wait_closed()
        transport.set_protocol.assert_called_once()

    asyncio.run(run())


@pytest.mark.parametrize("owner", [None, asyncio.Protocol(), NotImplementedError])
def test_close_does_not_overwrite_a_detached_or_reassigned_protocol(
    owner: object,
) -> None:
    async def run() -> None:
        client = PublicConnection(
            ClientProtocol(parse_uri("ws://localhost")), ping_interval=None
        )
        transport = Mock(spec=asyncio.Transport)
        if owner is NotImplementedError:
            transport.get_protocol.side_effect = NotImplementedError
        else:
            transport.get_protocol.return_value = owner
        client.connection_made(transport)
        client.connection_lost(ConnectionResetError("local test"))
        await client.wait_closed()
        transport.set_protocol.assert_not_called()

    asyncio.run(run())
