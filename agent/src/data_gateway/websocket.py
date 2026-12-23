"""Public WebSocket lifetime adapter; no market or trading behavior changes."""

import asyncio
from contextlib import suppress
import logging
from websockets.asyncio.client import ClientConnection


def release_error_frames(error: BaseException | None) -> None:
    """Drop closed transport frames while preserving error type, text and causes."""
    pending = [error]
    seen: set[int] = set()
    while pending and len(seen) < 32:
        item = pending.pop()
        if not isinstance(item, BaseException) or id(item) in seen:
            continue
        seen.add(id(item))
        item.__traceback__ = None
        pending.extend((item.__cause__, item.__context__))


class PublicConnection(ClientConnection):
    """Release SDK logging/exception cycles as soon as a transport closes."""

    def __init__(self, protocol, **kwargs):
        logger = protocol.logger
        super().__init__(protocol, **kwargs)
        self.logger = protocol.logger = logging.LoggerAdapter(logger, {"websocket_id": str(self.id)})

    def connection_lost(self, exc: Exception | None) -> None:
        # The SDK records parser EOFError with a traceback whose f_back points
        # at this callback. That retains connection -> TLS transport -> buffers
        # after an abort. Preserve its diagnostic identity, not its dead frames.
        try:
            super().connection_lost(exc)
        finally:
            # websockets 17 renamed recv_exc to connection_exc.
            for error in (
                self.protocol.parser_exc,
                self.protocol.handshake_exc,
                getattr(self, "recv_exc", None),
                getattr(self, "connection_exc", None),
            ):
                release_error_frames(error)

            # A Windows proactor transport can still point at this client after
            # close. Drop that edge, not the client's transport: queued reads
            # may still need it. TLS may have already detached the protocol.
            # Some transports reject protocol changes once closed.
            with suppress(NotImplementedError, RuntimeError):
                if self.transport.get_protocol() is self:
                    self.transport.set_protocol(asyncio.Protocol())
