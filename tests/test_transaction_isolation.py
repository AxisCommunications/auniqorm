"""Transactions and pinned connections belong to the task that opened them.

Runs against every SQL driver: aiosqlite and native SQLite always, and the
asyncpg, native PostgreSQL, aiomysql and native MySQL drivers when the
benchmark compose services are reachable (``benchmarks/compose.yaml``).
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import threading
import time
import uuid
from urllib.parse import urlparse

import pytest

from auniqorm import Database, spool_export
from auniqorm.exceptions import ConnectionError, QueryError
from auniqorm.sync import SyncDatabase

from ._services import MYSQL_URL, PG_URL, reachable

# (id, url or None for a temporary SQLite file, env switch, native, module, port)
DRIVERS = [
    ("sqlite", None, "AUNIQORM_SQLITE_NATIVE", False, "aiosqlite", None),
    ("sqlite-native", None, "AUNIQORM_SQLITE_NATIVE", True, "auniqorm_native", None),
    ("asyncpg", PG_URL, "AUNIQORM_PG_NATIVE", False, "asyncpg", 5432),
    ("postgres-native", PG_URL, "AUNIQORM_PG_NATIVE", True, "auniqorm_native", 5432),
    ("aiomysql", MYSQL_URL, "AUNIQORM_MYSQL_NATIVE", False, "aiomysql", 3306),
    ("mysql-native", MYSQL_URL, "AUNIQORM_MYSQL_NATIVE", True, "auniqorm_native", 3306),
]


def _configure(param, monkeypatch, tmp_path) -> str:
    _, url, env, native, module, port = param
    if port is not None:
        url = os.environ.get(f"{env}_TEST_URL", url)
        port = urlparse(url).port
    if importlib.util.find_spec(module) is None:
        pytest.skip(f"{module} is not installed")
    if port is not None and not reachable(port):
        pytest.skip(f"no database server on localhost:{port}")
    monkeypatch.setenv(env, "1" if native else "0")
    return url or f"sqlite:///{tmp_path / 'isolation.db'}"


@pytest.fixture(params=DRIVERS, ids=[driver[0] for driver in DRIVERS])
async def db(request, monkeypatch, tmp_path):
    url = _configure(request.param, monkeypatch, tmp_path)
    database = Database(url, models=False)
    try:
        await database.connect()
    except ConnectionError as exc:
        pytest.skip(f"cannot connect: {exc}")
    is_native = "Native" in type(database._driver).__name__
    assert is_native == request.param[3], type(database._driver).__name__
    table = f"txn_iso_{uuid.uuid4().hex[:10]}"
    await database.execute(
        f"CREATE TABLE {table} (id INT PRIMARY KEY, label VARCHAR(20))"
    )
    try:
        yield database, table
    finally:
        await database.execute(f"DROP TABLE {table}")
        assert not database._driver._live_scopes
        await database.disconnect()


async def _insert(database: Database, table: str, row_id: int, label: str) -> None:
    await database.execute(
        f"INSERT INTO {table} (id, label) VALUES (?, ?)",
        [row_id, label],
        paramstyle="qmark",
    )


async def _labels(database: Database, table: str) -> list[str]:
    rows = await database.fetch_all(f"SELECT label FROM {table} ORDER BY id")
    return [row["label"] for row in rows]


async def test_other_tasks_neither_join_nor_see_an_open_transaction(db) -> None:
    database, table = db
    started = asyncio.Event()
    seen: dict[str, int] = {}

    async def rolled_back() -> None:
        with pytest.raises(RuntimeError, match="roll back"):
            async with await database.transaction():
                await _insert(database, table, 1, "A")
                started.set()
                await asyncio.sleep(0.1)
                raise RuntimeError("roll back")

    async def outside() -> None:
        await started.wait()
        assert not database._driver.in_transaction
        await _insert(database, table, 2, "C")
        seen["A"] = await database.fetch_val(
            f"SELECT COUNT(*) FROM {table} WHERE label = ?", ["A"], paramstyle="qmark"
        )

    await asyncio.wait_for(asyncio.gather(rolled_back(), outside()), 10)

    assert seen["A"] == 0
    assert await _labels(database, table) == ["C"]


async def test_concurrent_transactions_commit_and_roll_back_independently(db) -> None:
    database, table = db

    async def commit_one() -> None:
        async with await database.transaction():
            await _insert(database, table, 1, "A")
            await asyncio.sleep(0.05)

    async def roll_back_one() -> None:
        with pytest.raises(RuntimeError, match="roll back"):
            async with await database.transaction():
                await _insert(database, table, 2, "B")
                await asyncio.sleep(0.05)
                raise RuntimeError("roll back")

    await asyncio.wait_for(asyncio.gather(commit_one(), roll_back_one()), 10)

    assert await _labels(database, table) == ["A"]


async def test_many_concurrent_transactions_release_their_connections(db) -> None:
    database, table = db

    async def one(row_id: int) -> None:
        async with await database.transaction():
            await _insert(database, table, row_id, f"r{row_id}")
            await asyncio.sleep(0)
            assert database._driver.in_transaction

    await asyncio.wait_for(asyncio.gather(*(one(i) for i in range(20))), 20)

    assert len(await _labels(database, table)) == 20
    assert not database._driver._live_scopes


async def test_tasks_outliving_a_transaction_cannot_reuse_it(db) -> None:
    database, table = db
    go = asyncio.Event()

    async def late_write() -> None:
        await go.wait()
        await _insert(database, table, 9, "late")

    async with await database.transaction():
        await _insert(database, table, 1, "inside")
        straggler = asyncio.create_task(late_write())
    go.set()

    with pytest.raises(QueryError, match="already ended"):
        await straggler
    assert await _labels(database, table) == ["inside"]


async def test_nested_transactions_use_savepoints(db) -> None:
    database, table = db

    async with await database.transaction():
        await _insert(database, table, 1, "outer")
        with pytest.raises(RuntimeError, match="inner"):
            async with await database.transaction():
                await _insert(database, table, 2, "inner")
                raise RuntimeError("inner")
        async with await database.transaction():
            await _insert(database, table, 3, "kept")
        assert database._driver.in_transaction

    assert not database._driver.in_transaction
    assert await _labels(database, table) == ["outer", "kept"]


async def test_streaming_respects_transaction_scope(db) -> None:
    database, table = db
    query = f"SELECT label FROM {table} ORDER BY id"
    for row_id in range(5):
        await _insert(database, table, row_id, f"r{row_id}")

    async with await database.transaction():
        await _insert(database, table, 10, "mine")
        rows = [row["label"] async for row in database.iterate(query, batch_size=2)]
        assert rows[-1] == "mine"
        batches = [
            batch async for batch in database.iterate_batches(query, batch_size=2)
        ]
        assert [len(batch) for batch in batches] == [2, 2, 2]

    started = asyncio.Event()

    async def other() -> None:
        with pytest.raises(RuntimeError, match="roll back"):
            async with await database.transaction():
                await _insert(database, table, 20, "other")
                started.set()
                await asyncio.sleep(0.05)
                raise RuntimeError("roll back")

    async def stream() -> list[str]:
        await started.wait()
        labels = [row["label"] async for row in database.iterate(query, batch_size=2)]
        labels += [
            row["label"]
            async for batch in database.iterate_batches(query, batch_size=4)
            for row in batch
        ]
        return labels

    _, labels = await asyncio.wait_for(asyncio.gather(other(), stream()), 10)
    expected = ["r0", "r1", "r2", "r3", "r4", "mine"]
    assert labels == expected * 2


async def test_cancelled_transaction_rolls_back_and_releases(db) -> None:
    database, table = db
    entered = asyncio.Event()

    async def work() -> None:
        async with await database.transaction():
            await _insert(database, table, 1, "cancelled")
            entered.set()
            await asyncio.sleep(10)

    task = asyncio.create_task(work())
    await asyncio.wait_for(entered.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not database._driver._live_scopes
    async with await database.transaction():
        await _insert(database, table, 2, "after")
    assert await _labels(database, table) == ["after"]


async def test_pinned_connection_scopes_its_transactions(db) -> None:
    database, table = db

    async with await database.connection():
        assert not database._driver.in_transaction
        await _insert(database, table, 1, "pinned")
        async with await database.transaction():
            assert database._driver.in_transaction
            await _insert(database, table, 2, "committed")
        assert not database._driver.in_transaction
        with pytest.raises(RuntimeError, match="roll back"):
            async with await database.transaction():
                await _insert(database, table, 3, "rolled back")
                raise RuntimeError("roll back")
        await _insert(database, table, 4, "after")

    assert not database._driver._live_scopes
    assert await _labels(database, table) == ["pinned", "committed", "after"]


@pytest.mark.parametrize(
    "isolation,expected", [("read_committed", 1), ("repeatable_read", 0)]
)
async def test_transaction_isolation_options(db, isolation, expected) -> None:
    database, table = db
    if database._protocol not in {"postgresql", "mysql"}:
        pytest.skip("transaction options are not supported by this backend")
    ready = asyncio.Event()
    written = asyncio.Event()

    async def writer() -> None:
        await ready.wait()
        try:
            await _insert(database, table, 1, "other")
        finally:
            written.set()

    task = asyncio.create_task(writer())
    try:
        async with await database.transaction(isolation=isolation):
            assert await database.fetch_val(f"SELECT COUNT(*) FROM {table}") == 0
            ready.set()
            await asyncio.wait_for(written.wait(), 5)
            await task
            assert await database.fetch_val(f"SELECT COUNT(*) FROM {table}") == expected
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_readonly_and_pinned_connection_options(db) -> None:
    database, table = db
    if database._protocol not in {"postgresql", "mysql"}:
        pytest.skip("transaction options are not supported by this backend")
    async with await database.connection():
        with pytest.raises(QueryError):
            async with await database.transaction(readonly=True):
                await _insert(database, table, 1, "blocked")
        async with await database.transaction(readonly=False, isolation="serializable"):
            await _insert(database, table, 2, "allowed")
        assert await _labels(database, table) == ["allowed"]


async def test_nested_options_are_rejected_without_affecting_outer(db) -> None:
    database, table = db
    if database._protocol not in {"postgresql", "mysql"}:
        pytest.skip("transaction options are not supported by this backend")
    async with await database.transaction():
        with pytest.raises(QueryError, match="savepoint"):
            async with await database.transaction(readonly=True):
                pass
        await _insert(database, table, 1, "outer")
    assert await _labels(database, table) == ["outer"]


async def test_invalid_or_unsupported_options_do_not_start_transaction(db) -> None:
    database, _ = db
    if database._protocol in {"postgresql", "mysql"}:
        with pytest.raises(ValueError, match="isolation"):
            async with await database.transaction(
                isolation="serializable; DROP TABLE x"
            ):
                pass
        with pytest.raises(ValueError, match="readonly"):
            async with await database.transaction(readonly="yes"):
                pass
    else:
        with pytest.raises(QueryError, match="does not support"):
            async with await database.transaction(readonly=True):
                pass
    assert not database._driver.in_transaction
    assert not database._driver._live_scopes


@pytest.mark.parametrize("mode", ["deferred", "immediate", "exclusive"])
async def test_sqlite_transaction_modes(db, mode) -> None:
    database, table = db
    if database._protocol != "sqlite":
        pytest.skip("SQLite transaction modes are backend-specific")
    async with await database.connection():
        async with await database.transaction(mode=mode):
            await _insert(database, table, 1, mode)
            with pytest.raises(QueryError, match="savepoint"):
                async with await database.transaction(mode="deferred"):
                    pass
        assert await _labels(database, table) == [mode]
        with pytest.raises(ValueError, match="mode"):
            async with await database.transaction(mode="immediate; SELECT 1"):
                pass
        assert not database._driver.in_transaction


async def test_sqlite_immediate_locks_other_connections(db) -> None:
    import sqlite3

    database, _ = db
    if database._protocol != "sqlite":
        pytest.skip("SQLite transaction modes are backend-specific")
    other = Database(database._url, models=False)
    await other.connect()
    try:
        await other.fetch_val("PRAGMA busy_timeout=0")
        async with await database.transaction(mode="immediate"):
            with pytest.raises((sqlite3.OperationalError, QueryError), match="locked"):
                async with await other.transaction(mode="immediate"):
                    pass
        async with await other.transaction(mode="immediate"):
            assert other._driver.in_transaction
    finally:
        await other.disconnect()


async def test_spooled_export_keeps_a_consistent_snapshot(db) -> None:
    database, table = db
    other = Database(database._url, models=False)
    await other.connect()
    ready = asyncio.Event()

    async def writer():
        await ready.wait()
        await _insert(other, table, 1, "other")

    task = asyncio.create_task(writer())

    async def produce():
        yield str(await database.fetch_val(f"SELECT COUNT(*) FROM {table}")).encode()
        ready.set()
        await asyncio.wait_for(task, 5)
        yield str(await database.fetch_val(f"SELECT COUNT(*) FROM {table}")).encode()

    try:
        spool = await spool_export(database, produce, max_bytes=2, timeout=10)
        assert not database._driver.in_transaction
        async with spool:
            assert b"".join([chunk async for chunk in spool.iter_chunks()]) == b"00"
        assert await database.fetch_val(f"SELECT COUNT(*) FROM {table}") == 1
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await other.disconnect()


async def test_postgres_deferrable_option_is_active(db) -> None:
    database, _ = db
    if database._protocol != "postgresql":
        pytest.skip("deferrable is PostgreSQL-specific")
    async with await database.transaction(
        isolation="serializable", readonly=True, deferrable=True
    ):
        assert await database.fetch_val("SHOW transaction_deferrable") == "on"


async def test_mysql_consistent_snapshot_precedes_first_read(db) -> None:
    database, table = db
    if database._protocol != "mysql":
        pytest.skip("consistent_snapshot is MySQL-specific")
    ready = asyncio.Event()

    async def writer() -> None:
        await ready.wait()
        await _insert(database, table, 1, "other")

    task = asyncio.create_task(writer())
    try:
        async with await database.transaction(
            isolation="repeatable_read", consistent_snapshot=True
        ):
            ready.set()
            await asyncio.wait_for(task, 5)
            assert await database.fetch_val(f"SELECT COUNT(*) FROM {table}") == 0
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    "param", DRIVERS[2:], ids=[driver[0] for driver in DRIVERS[2:]]
)
def test_sync_transaction_options(param, monkeypatch, tmp_path) -> None:
    url = _configure(param, monkeypatch, tmp_path)
    with SyncDatabase(url, models=False) as database:
        with database.transaction(isolation="serializable", readonly=True):
            assert database.fetch_val("SELECT 1") == 1
            with pytest.raises(QueryError, match="savepoint"):
                with database.transaction(readonly=False):
                    pass


@pytest.mark.parametrize("param", DRIVERS, ids=[driver[0] for driver in DRIVERS])
def test_sync_threads_have_independent_transactions(
    param, monkeypatch, tmp_path
) -> None:
    url = _configure(param, monkeypatch, tmp_path)
    table = f"txn_sync_{uuid.uuid4().hex[:10]}"
    insert = f"INSERT INTO {table} (id, label) VALUES (?, ?)"
    begun = threading.Event()
    seen: dict[str, int] = {}
    errors: list[BaseException] = []

    with SyncDatabase(url, models=False) as sdb:
        sdb.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, label VARCHAR(20))")

        def rolled_back() -> None:
            try:
                with sdb.transaction():
                    sdb.execute(insert, [1, "A"], paramstyle="qmark")
                    begun.set()
                    time.sleep(0.2)
                    raise RuntimeError("roll back")
            except RuntimeError:
                pass
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        def outside() -> None:
            try:
                assert begun.wait(5)
                sdb.execute(insert, [2, "B"], paramstyle="qmark")
                seen["A"] = sdb.fetch_val(
                    f"SELECT COUNT(*) FROM {table} WHERE label = ?",
                    ["A"],
                    paramstyle="qmark",
                )
            except BaseException as exc:  # pragma: no cover - reported below
                errors.append(exc)

        threads = [
            threading.Thread(target=rolled_back),
            threading.Thread(target=outside),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)

        try:
            assert not errors, errors
            assert seen["A"] == 0
            rows = sdb.fetch_all(f"SELECT label FROM {table} ORDER BY id")
            assert [row["label"] for row in rows] == ["B"]
        finally:
            sdb.execute(f"DROP TABLE {table}")
