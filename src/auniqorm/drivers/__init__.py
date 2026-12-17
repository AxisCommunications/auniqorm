# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""aUniqORM abstract base driver interface for database backends."""

from __future__ import annotations

import contextlib
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Literal, TypedDict

from auniqorm.drivers.registry import DriverRegistry
from auniqorm.exceptions import QueryError

if TYPE_CHECKING:
    from pymongo.read_concern import ReadConcern
    from pymongo.read_preferences import _ServerMode
    from pymongo.write_concern import WriteConcern
else:
    ReadConcern = Any
    _ServerMode = Any
    WriteConcern = Any


class TransactionOptions(TypedDict, total=False):
    """Backend-specific options for a transaction."""

    deferrable: bool | None
    consistent_snapshot: bool | None
    mode: Literal["deferred", "immediate", "exclusive"] | None
    read_concern: ReadConcern | None
    write_concern: WriteConcern | None
    read_preference: _ServerMode | None
    max_commit_time_ms: int | None


class _Scope:
    """A connection pinned for one asyncio task and the tasks it starts.

    ``depth`` counts open transaction levels (nested ones are savepoints) and
    ``pins`` open ``connection()`` contexts; the connection is released when
    both reach zero. Tasks still holding an ended scope must not reuse it.
    """

    __slots__ = ("began", "conn", "depth", "ended", "pins", "state")

    def __init__(self, conn: Any, state: Any, *, began: bool) -> None:
        self.conn = conn
        self.state = state  # driver-specific, e.g. asyncpg's Transaction
        self.began = began
        self.depth = 1 if began else 0
        self.pins = 0
        self.ended = False


class BaseDriver(ABC):
    """Abstract base class for database drivers.

    All database-specific drivers must implement this interface to ensure
    consistent behavior across different database backends.
    """

    SUPPORTS_MODELS = True
    SUPPORTS_COLLECTIONS = False

    def __init__(self, url: str, **options: Any) -> None:
        """Initialize the driver.

        Args:
            url: Database connection URL
            **options: Driver-specific options
        """
        self._url = url
        self._options = options
        self._connection: Any = None
        # Transactions and pinned connections belong to the asyncio task that
        # opened them (and tasks it starts), never to the shared driver.
        self._scope_var: ContextVar[_Scope | None] = ContextVar(
            f"auniqorm_scope_{id(self)}", default=None
        )
        self._live_scopes: set[_Scope] = set()

    @property
    @abstractmethod
    def is_connected(self) -> bool:
        """Check if the driver is connected to the database."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Whether a transaction is currently active on this driver."""
        return False

    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to the database."""
        ...

    @abstractmethod
    async def disconnect(self) -> None:
        """Close the database connection."""
        ...

    @abstractmethod
    async def execute(self, query: str, values: list[Any] | None = None) -> Any:
        """Execute a query without returning results.

        Args:
            query: SQL query string
            values: Query parameters

        Returns:
            Driver-specific result
        """
        ...

    async def execute_rowcount(
        self, query: str, values: list[Any] | None = None
    ) -> int:
        """Execute a write and return the number of rows it matched.

        Drivers that can report affected rows override this.  The default runs
        the statement and returns ``-1`` (unknown).
        """
        await self.execute(query, values)
        return -1

    @abstractmethod
    async def execute_many(self, query: str, values_list: list[list[Any]]) -> None:
        """Execute a query multiple times with different parameters.

        Args:
            query: SQL query string
            values_list: List of parameter lists
        """
        ...

    @abstractmethod
    async def fetch_one(
        self, query: str, values: list[Any] | None = None
    ) -> dict[str, Any] | None:
        """Fetch a single row.

        Args:
            query: SQL query string
            values: Query parameters

        Returns:
            Row as dictionary or None
        """
        ...

    @abstractmethod
    async def fetch_all(
        self, query: str, values: list[Any] | None = None
    ) -> list[dict[str, Any]]:
        """Fetch all rows.

        Args:
            query: SQL query string
            values: Query parameters

        Returns:
            List of rows as dictionaries
        """
        ...

    @abstractmethod
    async def fetch_val(
        self, query: str, values: list[Any] | None = None, column: int = 0
    ) -> Any:
        """Fetch a single value.

        Args:
            query: SQL query string
            values: Query parameters
            column: Column index

        Returns:
            Single value or None
        """
        ...

    # Transaction methods

    @abstractmethod
    async def begin(self) -> None:
        """Begin a transaction."""
        ...

    async def begin_with_options(
        self, *, isolation: str | None, readonly: bool | None, **options: Any
    ) -> None:
        """Begin a transaction with explicitly requested backend options."""
        names = list(options)
        if isolation is not None:
            names.append("isolation")
        if readonly is not None:
            names.append("readonly")
        raise QueryError(
            f"{type(self).__name__} does not support transaction option(s): "
            f"{', '.join(sorted(names))}"
        )

    def _check_transaction_options(
        self, options: dict[str, Any], supported: frozenset[str]
    ) -> None:
        unsupported = options.keys() - supported
        if unsupported:
            raise QueryError(
                f"{type(self).__name__} does not support transaction option(s): "
                f"{', '.join(sorted(unsupported))}"
            )

    async def _begin_sql_options(
        self,
        *,
        isolation: str | None,
        readonly: bool | None,
        before_begin: bool,
        deferrable: bool | None = None,
        consistent_snapshot: bool | None = None,
    ) -> None:
        levels = {
            "read_uncommitted": "READ UNCOMMITTED",
            "read_committed": "READ COMMITTED",
            "repeatable_read": "REPEATABLE READ",
            "serializable": "SERIALIZABLE",
        }
        if isolation is not None and (
            not isinstance(isolation, str) or isolation not in levels
        ):
            raise ValueError(f"Invalid transaction isolation: {isolation!r}")
        if readonly is not None and type(readonly) is not bool:
            raise ValueError("readonly must be a bool or None")
        if deferrable is not None and type(deferrable) is not bool:
            raise ValueError("deferrable must be a bool or None")
        if consistent_snapshot is not None and type(consistent_snapshot) is not bool:
            raise ValueError("consistent_snapshot must be a bool or None")
        if consistent_snapshot and isolation != "repeatable_read":
            raise ValueError("consistent_snapshot requires isolation='repeatable_read'")
        if self._scope_in_transaction():
            raise QueryError("Transaction options cannot be set on a savepoint")

        modes = []
        if isolation is not None:
            modes.append(f"ISOLATION LEVEL {levels[isolation]}")
        if readonly is not None:
            modes.append("READ ONLY" if readonly else "READ WRITE")
        if deferrable is not None:
            modes.append("DEFERRABLE" if deferrable else "NOT DEFERRABLE")
        if not modes and not consistent_snapshot:
            await self._scoped_begin()
            return
        statement = "SET TRANSACTION " + ", ".join(modes)

        await self._scoped_acquire()
        try:
            scope = self._scope()
            assert scope is not None
            if before_begin:
                try:
                    if modes:
                        await self._scope_statement(scope, statement)
                    if consistent_snapshot:
                        await self._scope_statement(
                            scope, "START TRANSACTION WITH CONSISTENT SNAPSHOT"
                        )
                        scope.depth = 1
                    else:
                        await self._scoped_begin()
                except BaseException:
                    await self._discard_scope(scope)
                    raise
            else:
                await self._scoped_begin()
                try:
                    await self._scope_statement(scope, statement)
                except BaseException:
                    await self._scoped_end(commit=False)
                    raise
        finally:
            await self._scoped_release()

    async def _discard_scope(self, scope: _Scope) -> None:
        """Discard a scope whose transaction setup may have changed session state."""
        self._end_scope(scope)
        await self._unpin_connection(scope, "release")

    async def _begin_sqlite_options(
        self,
        *,
        isolation: str | None,
        readonly: bool | None,
        options: dict[str, Any],
        start: Callable[[str], Awaitable[None]],
    ) -> None:
        self._check_transaction_options(options, frozenset({"mode"}))
        if isolation is not None or readonly is not None:
            raise QueryError(
                "SQLite does not support transaction isolation or readonly"
            )
        mode = options.get("mode")
        if mode is not None and (
            not isinstance(mode, str)
            or mode not in {"deferred", "immediate", "exclusive"}
        ):
            raise ValueError(f"Invalid SQLite transaction mode: {mode!r}")
        if self._scope_in_transaction():
            raise QueryError("Transaction options cannot be set on a savepoint")
        if mode is None:
            await self._scoped_begin()
            return
        await self._scoped_acquire()
        try:
            scope = self._scope()
            assert scope is not None
            await start(mode)
            scope.depth = 1
        finally:
            await self._scoped_release()

    @abstractmethod
    async def commit(self) -> None:
        """Commit the current transaction."""
        ...

    @abstractmethod
    async def rollback(self) -> None:
        """Rollback the current transaction."""
        ...

    # Task-scoped connections. The hook defaults suit native engines, whose
    # begin()/acquire() return handles that end and pool themselves; other
    # drivers override them.

    def _scope(self) -> _Scope | None:
        """The current task's pinned connection, if any."""
        scope = self._scope_var.get()
        if scope is not None and scope.ended:
            raise QueryError(
                "The transaction or pinned connection used by this task has "
                "already ended"
            )
        return scope

    def _scope_in_transaction(self) -> bool:
        scope = self._scope_var.get()
        return scope is not None and not scope.ended and scope.depth > 0

    async def _pin_connection(self, *, begin: bool) -> tuple[Any, Any]:
        """Pin a connection, in a transaction if *begin*; return it and state."""
        engine: Any = getattr(self, "_engine")
        return await (engine.begin() if begin else engine.acquire()), None

    async def _start_transaction(self, scope: _Scope) -> None:
        if scope.began:
            await self._scope_statement(scope, "BEGIN")
        else:
            await scope.conn.begin()

    async def _finish_transaction(self, scope: _Scope, *, commit: bool) -> None:
        """End the outermost transaction but keep the connection pinned."""
        if scope.began:
            # A transaction-mode handle would release itself on commit().
            await self._scope_statement(scope, "COMMIT" if commit else "ROLLBACK")
        else:
            await (scope.conn.commit() if commit else scope.conn.rollback())

    async def _scope_statement(self, scope: _Scope, sql: str) -> None:
        await scope.conn.execute(sql, None)

    async def _unpin_connection(self, scope: _Scope, end: str) -> None:
        """End the scope (``commit``, ``rollback`` or ``release``) and return
        its connection, even if ending fails."""
        handle = scope.conn
        try:
            if end != "release":
                await (handle.commit() if end == "commit" else handle.rollback())
        finally:
            if not handle.closed:
                await handle.release()

    def _end_scope(self, scope: _Scope) -> None:
        scope.ended = True
        self._live_scopes.discard(scope)
        if self._scope_var.get() is scope:
            self._scope_var.set(None)

    def _open_scope(self, pinned: tuple[Any, Any], *, began: bool) -> _Scope:
        scope = _Scope(*pinned, began=began)
        self._live_scopes.add(scope)
        self._scope_var.set(scope)
        return scope

    async def _scoped_begin(self) -> None:
        """Begin a transaction, or a savepoint when one is already open."""
        scope = self._scope()
        if scope is None:
            self._open_scope(await self._pin_connection(begin=True), began=True)
        elif scope.depth == 0:
            await self._start_transaction(scope)
            scope.depth = 1
        else:
            await self._scope_statement(scope, f"SAVEPOINT auniqorm_{scope.depth}")
            scope.depth += 1

    async def _scoped_end(self, *, commit: bool) -> None:
        """Commit or roll back the innermost open transaction level."""
        scope = self._scope_var.get()
        if scope is None or scope.depth == 0:
            return
        if scope.ended:
            if commit:
                raise QueryError("Cannot commit: the transaction has already ended")
            return
        if scope.depth > 1:
            scope.depth -= 1
            savepoint = f"auniqorm_{scope.depth}"
            if not commit:
                await self._scope_statement(scope, f"ROLLBACK TO SAVEPOINT {savepoint}")
            await self._scope_statement(scope, f"RELEASE SAVEPOINT {savepoint}")
            return
        scope.depth = 0
        if scope.pins:
            await self._finish_transaction(scope, commit=commit)
            return
        # Mark the scope ended before awaiting, so tasks sharing it cannot
        # issue statements on a connection that is being returned.
        self._end_scope(scope)
        await self._unpin_connection(scope, "commit" if commit else "rollback")

    async def _scoped_acquire(self) -> None:
        """Pin a connection for the current task without a transaction."""
        scope = self._scope()
        if scope is None:
            scope = self._open_scope(
                await self._pin_connection(begin=False), began=False
            )
        scope.pins += 1

    async def _scoped_release(self) -> None:
        scope = self._scope_var.get()
        if scope is None or scope.ended or scope.pins == 0:
            return
        scope.pins -= 1
        if scope.pins == 0 and scope.depth == 0:
            self._end_scope(scope)
            await self._unpin_connection(scope, "release")

    @staticmethod
    async def _guarded(operation: Awaitable[None], action: str) -> None:
        """Await *operation*, reporting driver errors as ``QueryError``."""
        try:
            await operation
        except QueryError:
            raise
        except Exception as e:
            raise QueryError(f"{action} failed: {e}") from e

    async def _release_all_scopes(self) -> None:
        """Roll back and release every pinned connection, e.g. on disconnect."""
        for scope in list(self._live_scopes):
            self._end_scope(scope)
            with contextlib.suppress(Exception):
                await self._unpin_connection(scope, "release")

    async def iterate(
        self, query: str, values: list[Any] | None = None, *, batch_size: int = 500
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield rows one at a time using server-side or batched cursors.

        Default implementation fetches all and yields — drivers may override
        with true cursor-based streaming.
        """
        rows = await self.fetch_all(query, values)
        for row in rows:
            yield row

    async def iterate_batches(
        self,
        query: str,
        values: list[Any] | None = None,
        *,
        batch_size: int = 500,
    ) -> AsyncIterator[list[dict[str, Any]]]:
        """Yield whole batches from the cursor without per-row overhead.

        Default implementation fetches all and yields as a single batch —
        drivers may override with true cursor-based chunking.
        """
        rows = await self.fetch_all(query, values)
        for i in range(0, len(rows), batch_size):
            yield rows[i : i + batch_size]


__all__ = ["BaseDriver", "DriverRegistry"]
