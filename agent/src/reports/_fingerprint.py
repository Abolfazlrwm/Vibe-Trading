"""File identities shared by the report index and off-page verification caches."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
import stat
from struct import Struct
import sys
from typing import BinaryIO

# USN_RECORD_V2: read the length, version, file and parent references and USN.
# Require the rest of the fixed header, but never retain the filename.
_USN_HEADER = Struct("<IHHQQq28x")

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes
    import msvcrt

    _FSCTL_READ_FILE_USN_DATA = 0x000900EB
    _RECORD_BYTES = 1024  # Fixed fields and up to 255 UTF-16 filename characters.
    _query = ctypes.WinDLL("kernel32").DeviceIoControl
    _query.argtypes = (
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
        wintypes.LPVOID,
    )
    _query.restype = wintypes.BOOL


def _parse_usn(record: bytes) -> int | None:
    if len(record) < _USN_HEADER.size:
        return None
    length, major, _, _, _, usn = _USN_HEADER.unpack_from(record)
    if major != 2 or not _USN_HEADER.size <= length <= len(record) or usn <= 0:
        return None
    return usn


def _file_usn(stream: BinaryIO) -> int | None:
    """Query only this file, not the volume. Not all filesystems support USNs."""
    if sys.platform == "win32":
        handle = msvcrt.get_osfhandle(stream.fileno())
        record = ctypes.create_string_buffer(_RECORD_BYTES)
        size = wintypes.DWORD()
        if not _query(
            handle,
            _FSCTL_READ_FILE_USN_DATA,
            None,
            0,
            record,
            len(record),
            ctypes.byref(size),
            None,
        ):
            return None
        return _parse_usn(record.raw[: size.value])
    return None


def _revision(path: str | Path) -> int | bytes:
    # Shares without a change journal need a streaming content key. A read
    # failure propagates to the catalog rather than reusing stale metadata.
    with open(path, "rb") as stream:
        usn = _file_usn(stream)
        if usn is not None:
            return usn
        return hashlib.file_digest(stream, "sha256").digest()


def fingerprint(
    path: str | Path, info: os.stat_result | None = None
) -> tuple[int | bytes, ...]:
    """Identify an input for cache reuse, never instead of verifying a selected row.

    Args:
        path: Local report input.
        info: Optional result of a non-following stat from the directory scan.

    Returns:
        Identity, mode, size and timestamps, plus a Windows file revision.

    Raises:
        OSError: The report input could not be inspected.
    """
    # DirEntry caches the parent directory's view on Windows. The first scan
    # of a subdirectory may otherwise appear to change its own write time.
    if info is None or (sys.platform == "win32" and stat.S_ISDIR(info.st_mode)):
        info = os.stat(path, follow_symlinks=False)
    key = (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )
    # Windows ctime is creation time. A same-size edit with a preserved mtime
    # must still invalidate search, ranking and the verified off-page count.
    if sys.platform == "win32" and stat.S_ISREG(info.st_mode):
        return (*key, _revision(path))
    return key
