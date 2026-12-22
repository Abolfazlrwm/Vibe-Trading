"""Exclusive file locks for Desk evaluation snapshots and run ownership."""

from __future__ import annotations

import errno
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

_RETRY_SECONDS = 0.05


@contextmanager
def exclusive_lock(path: Path, *, blocking: bool = True) -> Iterator[BinaryIO]:
    """Hold a process lock until its file descriptor closes.

    Args:
        path: Persistent sidecar file shared by all writers.
        blocking: Wait for a snapshot writer, or fail fast for run ownership.

    Yields:
        The open file, so POSIX workers can inherit the descriptor.

    Raises:
        BlockingIOError: If a nonblocking acquisition finds another owner.
    """
    with path.open("a+b") as handle:
        if sys.platform == "win32":
            import msvcrt

            # All contenders must lock the same byte, even on a nonempty file.
            # LK_LOCK stops retrying after ten seconds, unlike blocking flock.
            handle.seek(0)
            while True:
                try:
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                        raise
                    if not blocking:
                        raise BlockingIOError(errno.EAGAIN, "Lock held", path) from exc
                    time.sleep(_RETRY_SECONDS)
        else:
            import fcntl

            flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
            fcntl.flock(handle, flags)
        yield handle
