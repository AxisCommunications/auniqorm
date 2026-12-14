# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Bounded exports prepared inside a consistent database snapshot."""

from __future__ import annotations

import asyncio
import math
import sys
import tempfile
from collections.abc import AsyncGenerator, Callable
from contextlib import aclosing
from typing import TYPE_CHECKING, BinaryIO

from auniqorm.exceptions import ConnectionError, ExportTooLargeError, QueryError

if TYPE_CHECKING:
    from types import TracebackType

    from auniqorm.connection import Database

_BUFFER_SIZE = 64 * 1024


def _write_all(file: BinaryIO, data: bytes | bytearray) -> None:
    remaining = memoryview(data)
    while remaining:
        written = file.write(remaining)
        if written is None or written <= 0:
            raise OSError("Temporary export file could not be written")
        remaining = remaining[written:]


async def _finish_task[T](
    task: asyncio.Task[T], *, on_cancel: Callable[[T], None] | None = None
) -> T:
    """Wait for cleanup or an in-flight file operation despite cancellation."""
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as cancelled:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        try:
            result = task.result()
            if on_cancel is not None:
                await _file_io(lambda: on_cancel(result))
        except Exception as exc:
            raise cancelled from exc
        raise


async def _file_io[T](
    operation: Callable[[], T], *, on_cancel: Callable[[T], None] | None = None
) -> T:
    return await _finish_task(
        asyncio.create_task(asyncio.to_thread(operation)), on_cancel=on_cancel
    )


class SpooledExport:
    """A completed temporary export; close it after sending or discarding it."""

    def __init__(self, file: BinaryIO, size: int) -> None:
        self._file = file
        self._lock = asyncio.Lock()
        self.size = size

    async def __aenter__(self) -> SpooledExport:
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc_val: BaseException | None,
        _exc_tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the temporary file; safe to call more than once."""

        async def close() -> None:
            async with self._lock:
                await _file_io(self._file.close)

        await _finish_task(asyncio.create_task(close()))

    async def iter_chunks(
        self, chunk_size: int = _BUFFER_SIZE
    ) -> AsyncGenerator[bytes, None]:
        """Yield file contents and close the file on exhaustion or close."""
        try:
            if type(chunk_size) is not int or chunk_size <= 0:
                raise ValueError("chunk_size must be a positive integer")
            while True:
                async with self._lock:
                    chunk = await _file_io(lambda: self._file.read(chunk_size))
                if not chunk:
                    break
                yield chunk
        finally:
            await self.aclose()


async def spool_export(
    db: Database,
    producer: Callable[[], AsyncGenerator[bytes, None]],
    *,
    max_bytes: int,
    timeout: float,
) -> SpooledExport:
    """Prepare bytes in a consistent transaction before returning a spool.

    The producer runs inside the transaction. Its database reads must use *db*.
    ``max_bytes`` bounds the output and ``timeout`` bounds preparation in
    seconds. The caller owns the returned spool and must close it.
    """
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, int | float)
        or timeout > sys.float_info.max
        or (isinstance(timeout, float) and not math.isfinite(timeout))
        or timeout <= 0
    ):
        raise ValueError("timeout must be a positive finite number of seconds")
    driver = db._driver
    if driver is None:
        raise ConnectionError("Not connected to database")
    if driver.in_transaction or driver._scope() is not None:
        raise QueryError("Cannot spool an export inside a transaction or pinned scope")

    if db.protocol in {"postgresql", "mysql"}:
        transaction = await db.transaction(isolation="repeatable_read", readonly=True)
    elif db.protocol == "sqlite":
        transaction = await db.transaction()
    elif db.protocol == "mongodb":
        from pymongo.read_concern import ReadConcern
        from pymongo.write_concern import WriteConcern

        transaction = await db.transaction(
            read_concern=ReadConcern("snapshot"),
            write_concern=WriteConcern(w="majority"),
        )
    else:
        raise QueryError(f"Consistent exports are not supported for {db.protocol}")

    file: BinaryIO | None = None
    size = 0
    pending = bytearray()
    try:
        async with asyncio.timeout(timeout):
            file = await _file_io(
                lambda: tempfile.TemporaryFile(mode="w+b", buffering=0),
                on_cancel=lambda opened: opened.close(),
            )
            async with transaction:
                if db.protocol == "sqlite" and await db.fetch_val(
                    "PRAGMA read_uncommitted"
                ):
                    raise QueryError(
                        "Consistent SQLite exports require read_uncommitted=OFF"
                    )
                async with aclosing(producer()) as chunks:
                    count = 0
                    async for chunk in chunks:
                        if not isinstance(chunk, bytes):
                            raise TypeError("Export chunks must be bytes")
                        size += len(chunk)
                        if size > max_bytes:
                            raise ExportTooLargeError(
                                f"Export exceeds max_bytes ({max_bytes})"
                            )
                        if len(chunk) >= _BUFFER_SIZE:
                            if pending:
                                await _file_io(lambda: _write_all(file, pending))
                                pending.clear()
                            await _file_io(lambda: _write_all(file, chunk))
                        else:
                            pending.extend(chunk)
                            if len(pending) >= _BUFFER_SIZE:
                                await _file_io(lambda: _write_all(file, pending))
                                pending.clear()
                        count += 1
                        if count % 256 == 0:
                            await asyncio.sleep(0)
                    if pending:
                        await _file_io(lambda: _write_all(file, pending))
                await _file_io(lambda: file.seek(0))
        return SpooledExport(file, size)
    except BaseException:
        if file is not None:
            await _file_io(file.close)
        raise
