from __future__ import annotations

import asyncio
import threading
from unittest.mock import AsyncMock, MagicMock

import pytest

from auniqorm import (
    Database,
    ExportTooLargeError,
    QueryError,
    SpooledExport,
    spool_export,
)
from auniqorm import export as export_module


@pytest.fixture(params=[False, True], ids=["sqlite", "sqlite-native"])
async def database(request, monkeypatch):
    monkeypatch.setenv("AUNIQORM_SQLITE_NATIVE", "1" if request.param else "0")
    db = Database("sqlite://:memory:", models=False)
    await db.connect()
    await db.execute("CREATE TABLE items (id INTEGER)")
    try:
        yield db
    finally:
        await db.disconnect()


async def test_export_finishes_transaction_before_reading(database):
    await database.execute("INSERT INTO items VALUES (1)")
    large = b"x" * 70000

    async def produce():
        assert database._driver.in_transaction
        yield str(await database.fetch_val("SELECT COUNT(*) FROM items")).encode()
        yield large

    spool = await spool_export(database, produce, max_bytes=70001, timeout=5)
    assert spool.size == 70001
    assert not database._driver.in_transaction
    assert not database._driver._live_scopes
    async with spool:
        chunks = [chunk async for chunk in spool.iter_chunks(4096)]
    assert b"".join(chunks) == b"1" + large
    assert spool._file.closed


async def test_empty_export(database):
    async def produce():
        if False:
            yield b""

    spool = await spool_export(database, produce, max_bytes=1, timeout=5)
    assert spool.size == 0
    assert [chunk async for chunk in spool.iter_chunks()] == []
    assert spool._file.closed


async def test_stopped_export_stream_can_be_closed(database):
    async def produce():
        yield b"abc"

    spool = await spool_export(database, produce, max_bytes=3, timeout=5)
    chunks = spool.iter_chunks(1)
    assert await anext(chunks) == b"a"
    await chunks.aclose()
    assert spool._file.closed


async def test_invalid_export_chunk_size_closes_file(database):
    async def produce():
        yield b"abc"

    spool = await spool_export(database, produce, max_bytes=3, timeout=5)
    with pytest.raises(ValueError, match="chunk_size"):
        await anext(spool.iter_chunks(0))
    assert spool._file.closed


async def test_export_limit_rolls_back_and_closes_producer_and_file(
    database, monkeypatch
):
    created = []
    original = export_module.tempfile.TemporaryFile

    def temp_file(*args, **kwargs):
        file = original(*args, **kwargs)
        created.append(file)
        return file

    monkeypatch.setattr(export_module.tempfile, "TemporaryFile", temp_file)
    finalized = []

    async def produce():
        try:
            await database.execute("INSERT INTO items VALUES (1)")
            yield b"abc"
            yield b"de"
        finally:
            finalized.append(True)

    with pytest.raises(ExportTooLargeError, match="max_bytes"):
        await spool_export(database, produce, max_bytes=4, timeout=5)
    assert finalized == [True]
    assert created[0].closed
    assert await database.fetch_val("SELECT COUNT(*) FROM items") == 0
    assert not database._driver._live_scopes


async def test_export_write_failure_rolls_back(database, monkeypatch):
    async def produce():
        await database.execute("INSERT INTO items VALUES (1)")
        yield b"x" * 65536

    def fail_write(file, data):
        raise OSError("disk full")

    monkeypatch.setattr(export_module, "_write_all", fail_write)
    with pytest.raises(OSError, match="disk full"):
        await spool_export(database, produce, max_bytes=65536, timeout=5)
    assert await database.fetch_val("SELECT COUNT(*) FROM items") == 0
    assert not database._driver._live_scopes


def test_export_handles_partial_file_writes():
    output = bytearray()

    class PartialFile:
        def write(self, data):
            output.extend(data[:2])
            return min(2, len(data))

    export_module._write_all(PartialFile(), b"abcdef")
    assert output == b"abcdef"


async def test_export_rejects_non_byte_chunks(database):
    async def produce():
        yield "not bytes"

    with pytest.raises(TypeError, match="bytes"):
        await spool_export(database, produce, max_bytes=10, timeout=5)
    assert not database._driver._live_scopes


@pytest.mark.parametrize("cancel", [False, True], ids=["timeout", "cancellation"])
async def test_export_timeout_and_cancellation_clean_up(database, monkeypatch, cancel):
    created = []
    original = export_module.tempfile.TemporaryFile

    def temp_file(*args, **kwargs):
        file = original(*args, **kwargs)
        created.append(file)
        return file

    monkeypatch.setattr(export_module.tempfile, "TemporaryFile", temp_file)
    started = asyncio.Event()
    finalized = asyncio.Event()

    async def produce():
        try:
            started.set()
            await asyncio.Event().wait()
            yield b"unreachable"
        finally:
            finalized.set()

    task = asyncio.create_task(
        spool_export(database, produce, max_bytes=10, timeout=10 if cancel else 0.05)
    )
    await started.wait()
    if cancel:
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else TimeoutError):
        await task
    assert finalized.is_set()
    assert created[0].closed
    assert not database._driver._live_scopes


async def test_empty_chunks_cannot_bypass_export_timeout(database):
    async def produce():
        while True:
            yield b""

    with pytest.raises(TimeoutError):
        await spool_export(database, produce, max_bytes=1, timeout=0.01)
    assert not database._driver._live_scopes


async def test_export_waits_for_inflight_write_before_closing(database, monkeypatch):
    started = threading.Event()
    finish = threading.Event()
    original = export_module._write_all
    files = []

    def slow_write(file, data):
        files.append(file)
        started.set()
        if not finish.wait(5):
            raise RuntimeError("test write timed out")
        original(file, data)

    monkeypatch.setattr(export_module, "_write_all", slow_write)

    async def produce():
        yield b"x" * 65536

    task = asyncio.create_task(
        spool_export(database, produce, max_bytes=65536, timeout=5)
    )
    try:
        assert await asyncio.to_thread(started.wait, 2)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        assert not files[0].closed
    finally:
        finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert files[0].closed
    assert not database._driver._live_scopes


async def test_export_timeout_closes_file_created_after_deadline(database, monkeypatch):
    started = threading.Event()
    finish = threading.Event()
    files = []
    original = export_module.tempfile.TemporaryFile

    def slow_create(*args, **kwargs):
        started.set()
        if not finish.wait(5):
            raise RuntimeError("test creation timed out")
        file = original(*args, **kwargs)
        files.append(file)
        return file

    monkeypatch.setattr(export_module.tempfile, "TemporaryFile", slow_create)

    async def produce():
        yield b"not reached"

    task = asyncio.create_task(
        spool_export(database, produce, max_bytes=10, timeout=0.05)
    )
    try:
        assert await asyncio.to_thread(started.wait, 2)
        await asyncio.sleep(0.1)
        assert not task.done()
    finally:
        finish.set()
    with pytest.raises(TimeoutError):
        await task
    assert files[0].closed
    assert not database._driver._live_scopes


async def test_cancelled_spool_read_waits_before_closing():
    started = threading.Event()
    finish = threading.Event()

    class SlowFile:
        closed = False

        def read(self, size):
            started.set()
            if not finish.wait(5):
                raise RuntimeError("test read timed out")
            return b"data"

        def close(self):
            self.closed = True

    file = SlowFile()
    spool = SpooledExport(file, 4)
    chunks = spool.iter_chunks()
    task = asyncio.create_task(anext(chunks))
    try:
        assert await asyncio.to_thread(started.wait, 2)
        task.cancel()
        await asyncio.sleep(0)
        assert not file.closed
        assert not task.done()
    finally:
        finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert file.closed


async def test_cancelled_close_waits_for_inflight_read():
    started = threading.Event()
    finish = threading.Event()

    class SlowFile:
        closed = False

        def read(self, size):
            started.set()
            if not finish.wait(5):
                raise RuntimeError("test read timed out")
            return b"data"

        def close(self):
            self.closed = True

    file = SlowFile()
    spool = SpooledExport(file, 4)
    chunks = spool.iter_chunks()
    reader = asyncio.create_task(anext(chunks))
    try:
        assert await asyncio.to_thread(started.wait, 2)
        closing = asyncio.create_task(spool.aclose())
        await asyncio.sleep(0)
        closing.cancel()
        await asyncio.sleep(0)
        assert not closing.done()
        assert not file.closed
    finally:
        finish.set()
    assert await reader == b"data"
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert file.closed
    await chunks.aclose()


async def test_export_rejects_existing_transaction_and_pinned_connection(database):
    async def produce():
        yield b"not reached"

    async with await database.transaction():
        with pytest.raises(QueryError, match="transaction or pinned"):
            await spool_export(database, produce, max_bytes=10, timeout=5)
        assert database._driver.in_transaction
    async with await database.connection():
        with pytest.raises(QueryError, match="transaction or pinned"):
            await spool_export(database, produce, max_bytes=10, timeout=5)


async def test_sqlite_export_rejects_read_uncommitted(database):
    await database.fetch_val("PRAGMA read_uncommitted=1")

    async def produce():
        yield b"not reached"

    with pytest.raises(QueryError, match="read_uncommitted"):
        await spool_export(database, produce, max_bytes=10, timeout=5)
    assert not database._driver._live_scopes


@pytest.mark.parametrize(
    "max_bytes,timeout",
    [(0, 1), (True, 1), (1, 0), (1, float("inf")), (1, float("nan")), (1, 10**1000)],
)
async def test_invalid_export_limits(max_bytes, timeout):
    async def produce():
        yield b"not reached"

    with pytest.raises(ValueError):
        await spool_export(
            Database("sqlite://:memory:"), produce, max_bytes=max_bytes, timeout=timeout
        )


@pytest.mark.parametrize("protocol", ["postgresql", "mysql", "mongodb"])
async def test_backend_snapshot_options(protocol):
    db = Database(f"{protocol}://localhost/example", models=False)
    driver = MagicMock()
    driver.in_transaction = False
    driver._scope.return_value = None
    driver.begin_with_options = AsyncMock()
    driver.commit = AsyncMock()
    db._driver = driver

    async def produce():
        yield b"example"

    spool = await spool_export(db, produce, max_bytes=10, timeout=5)
    try:
        kwargs = driver.begin_with_options.await_args.kwargs
        if protocol == "mongodb":
            assert kwargs["read_concern"].level == "snapshot"
            assert kwargs["write_concern"].document["w"] == "majority"
        else:
            assert kwargs == {"isolation": "repeatable_read", "readonly": True}
        driver.commit.assert_awaited_once()
    finally:
        await spool.aclose()


async def test_commit_failure_discards_spool(monkeypatch):
    db = Database("postgresql://localhost/example", models=False)
    driver = MagicMock()
    driver.in_transaction = False
    driver._scope.return_value = None
    driver.begin_with_options = AsyncMock()
    driver.commit = AsyncMock(side_effect=QueryError("commit failed"))
    db._driver = driver
    created = []
    original = export_module.tempfile.TemporaryFile

    def temp_file(*args, **kwargs):
        file = original(*args, **kwargs)
        created.append(file)
        return file

    monkeypatch.setattr(export_module.tempfile, "TemporaryFile", temp_file)

    async def produce():
        yield b"example"

    with pytest.raises(QueryError, match="commit failed"):
        await spool_export(db, produce, max_bytes=10, timeout=5)
    assert created[0].closed
