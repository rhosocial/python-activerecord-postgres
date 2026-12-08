# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/connection/test_reconnect_guards_unit.py
"""Database-free tests for the PostgreSQL reconnect and retry guards.

The core helpers under test:

- ``ensure_reconnect_allowed`` refuses to replace a connection that an active
  transaction owns (``ConnectionLostError``);
- ``retry_allowed`` is the explicit ``retry_on_transient`` opt-in.

The fakes below model a session that died: every cursor operation raises a
driver error, and ``close()`` is recorded so a test can prove the old
connection was not torn down. No PostgreSQL server is needed.
"""

import threading
import time
from unittest.mock import AsyncMock, MagicMock

import pytest

psycopg = pytest.importorskip("psycopg")

from rhosocial.activerecord.backend.base.execution import (  # noqa: E402
    AsyncExecutionMixin,
    ExecutionMixin,
)
from rhosocial.activerecord.backend.errors import (  # noqa: E402
    ConnectionLostError,
    OperationalError,
    TransactionError,
)
from rhosocial.activerecord.backend.impl.postgres.backend import (  # noqa: E402
    AsyncPostgresBackend,
    PostgresBackend,
)
from rhosocial.activerecord.backend.result import QueryResult  # noqa: E402
from rhosocial.activerecord.backend.transaction import TransactionState  # noqa: E402


def _make_backend(**overrides) -> PostgresBackend:
    """Build a sync backend without opening a connection."""
    return PostgresBackend(database="reconnect_guard_db", **overrides)


def _make_async_backend(**overrides) -> AsyncPostgresBackend:
    """Build an async backend without opening a connection."""
    options = overrides.pop("options", None)
    backend = AsyncPostgresBackend(database="reconnect_guard_db", **overrides)
    if options:
        backend.config.options.update(options)
    return backend


def _transient_error() -> OperationalError:
    """A lost connection, as the shared mapper reports it."""
    error = OperationalError("server closed the connection unexpectedly")
    error.transient = True
    return error


class _DeadCursor:
    """Sync cursor whose every statement fails like a dead session."""

    def __init__(self, error: Exception):
        self.error = error
        self.closed = False

    def execute(self, *args):
        raise self.error

    def close(self):
        self.closed = True


class _DeadConnection:
    """Sync connection that is no longer usable."""

    def __init__(self, error: Exception = None):
        self.error = error or psycopg.OperationalError(
            "server closed the connection unexpectedly"
        )
        self.closed = False

    def cursor(self):
        return _DeadCursor(self.error)

    def close(self):
        self.closed = True


class _AsyncDeadCursor(_DeadCursor):
    async def execute(self, *args):
        raise self.error

    async def close(self):
        self.closed = True


class _AsyncDeadConnection(_DeadConnection):
    def cursor(self):
        return _AsyncDeadCursor(self.error)

    async def close(self):
        self.closed = True


class _LiveCursor:
    def __init__(self):
        self.closed = False

    def execute(self, *args):
        pass

    def close(self):
        self.closed = True


class _AsyncLiveCursor(_LiveCursor):
    async def execute(self, *args):
        pass

    async def close(self):
        self.closed = True


class _LiveConnection:
    def __init__(self):
        self.closed = False
        self.broken = False
        self.autocommit = False
        self.commit_calls = 0

    def cursor(self):
        return _LiveCursor()

    def commit(self):
        self.commit_calls += 1

    def close(self):
        self.closed = True


class _AsyncLiveConnection(_LiveConnection):
    def cursor(self):
        return _AsyncLiveCursor()

    async def commit(self):
        self.commit_calls += 1

    async def close(self):
        self.closed = True


class _Manager:
    """Transaction manager double with an explicit active flag."""

    def __init__(self, is_active: bool = False, rollback_error: Exception = None):
        self.is_active = is_active
        self.rollback_error = rollback_error
        self.rollback_calls = 0
        self.state = TransactionState.INACTIVE
        self.is_failed = False

    def rollback(self):
        self.rollback_calls += 1
        if self.rollback_error is not None:
            raise self.rollback_error


class _AsyncManager(_Manager):
    async def rollback(self):
        self.rollback_calls += 1
        if self.rollback_error is not None:
            raise self.rollback_error


class TestCursorReconnectGuard:
    """The pre-ping must never replace a transaction's connection."""

    def test_get_cursor_keeps_the_transaction_connection(self):
        backend = _make_backend()
        connection = _DeadConnection()
        backend._connection = connection
        backend._transaction_manager = _Manager(is_active=True)
        backend._reconnect = MagicMock(return_value=True)

        cursor = backend._get_cursor()

        # No probe and no reconnect: the transaction's connection is kept
        # even when it is dead, so the caller's abort path stays coherent.
        assert isinstance(cursor, _DeadCursor)
        assert backend._connection is connection
        backend._reconnect.assert_not_called()

    def test_get_cursor_refuses_reconnect_while_a_commit_is_in_flight(self):
        """A commit drops the manager level before issuing COMMIT."""
        backend = _make_backend()
        connection = _DeadConnection()
        manager = _Manager(is_active=False)
        manager.state = TransactionState.ACTIVE
        backend._connection = connection
        backend._transaction_manager = manager

        with pytest.raises(ConnectionLostError):
            backend._get_cursor()

        assert backend._connection is connection
        assert connection.closed is False

    def test_ping_refuses_reconnect_inside_transaction(self):
        backend = _make_backend()
        connection = _DeadConnection()
        backend._connection = connection
        backend._transaction_manager = _Manager(is_active=True)

        with pytest.raises(ConnectionLostError):
            backend.ping(reconnect=True)

        assert backend._connection is connection
        assert connection.closed is False

    def test_get_cursor_reconnects_when_idle(self):
        backend = _make_backend()
        backend._connection = _DeadConnection()
        live = _LiveConnection()

        def fake_reconnect():
            backend._connection = live
            return True

        backend._reconnect = fake_reconnect

        cursor = backend._get_cursor()

        assert isinstance(cursor, _LiveCursor)
        assert backend._connection is live


class TestAsyncCursorReconnectGuard:
    """Async counterpart of the pre-ping guard."""

    @pytest.mark.asyncio
    async def test_get_cursor_keeps_the_transaction_connection(self):
        backend = _make_async_backend()
        connection = _AsyncDeadConnection()
        backend._connection = connection
        backend._transaction_manager = _AsyncManager(is_active=True)
        backend._reconnect = AsyncMock(return_value=True)

        cursor = await backend._get_cursor()

        assert isinstance(cursor, _AsyncDeadCursor)
        assert backend._connection is connection
        backend._reconnect.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_ping_refuses_reconnect_inside_transaction(self):
        backend = _make_async_backend()
        connection = _AsyncDeadConnection()
        backend._connection = connection
        backend._transaction_manager = _AsyncManager(is_active=True)

        with pytest.raises(ConnectionLostError):
            await backend.ping(reconnect=True)

        assert backend._connection is connection
        assert connection.closed is False

    @pytest.mark.asyncio
    async def test_get_cursor_reconnects_when_idle(self):
        backend = _make_async_backend()
        backend._connection = _AsyncDeadConnection()
        live = _AsyncLiveConnection()

        async def fake_reconnect():
            backend._connection = live
            return True

        backend._reconnect = fake_reconnect

        cursor = await backend._get_cursor()

        assert isinstance(cursor, _AsyncLiveCursor)
        assert backend._connection is live


class TestExecuteRetryPolicy:
    """Replaying a statement requires an explicit opt-in."""

    def test_no_retry_by_default(self, monkeypatch):
        backend = _make_backend()
        backend._reconnect = MagicMock(return_value=True)
        error = _transient_error()
        attempts = []

        def fake_execute(self, sql, params=None, *, options=None):
            attempts.append(sql)
            raise error

        monkeypatch.setattr(ExecutionMixin, "execute", fake_execute)

        with pytest.raises(OperationalError) as exc_info:
            backend.execute("CALL do_work()", max_retries=2)

        assert exc_info.value is error
        assert len(attempts) == 1
        backend._reconnect.assert_not_called()

    def test_retry_with_the_opt_in(self, monkeypatch):
        backend = _make_backend(options={"retry_on_transient": True})
        backend._reconnect = MagicMock(return_value=True)
        attempts = []

        def fake_execute(self, sql, params=None, *, options=None):
            attempts.append(sql)
            if len(attempts) == 1:
                raise _transient_error()
            return QueryResult(affected_rows=1, duration=0.0)

        monkeypatch.setattr(ExecutionMixin, "execute", fake_execute)

        result = backend.execute("INSERT INTO t VALUES (1)", max_retries=1)

        assert result.affected_rows == 1
        assert len(attempts) == 2
        backend._reconnect.assert_called_once()

    def test_no_retry_inside_a_transaction_even_with_the_opt_in(self, monkeypatch):
        backend = _make_backend(options={"retry_on_transient": True})
        backend._transaction_manager = _Manager(is_active=True)
        backend._reconnect = MagicMock(return_value=True)
        error = _transient_error()
        attempts = []

        def fake_execute(self, sql, params=None, *, options=None):
            attempts.append(sql)
            raise error

        monkeypatch.setattr(ExecutionMixin, "execute", fake_execute)

        with pytest.raises(OperationalError) as exc_info:
            backend.execute("INSERT INTO t VALUES (1)", max_retries=2)

        assert exc_info.value is error
        assert len(attempts) == 1
        backend._reconnect.assert_not_called()


class TestAsyncExecuteRetryPolicy:
    """Async counterpart of the retry policy."""

    @pytest.mark.asyncio
    async def test_no_retry_by_default(self, monkeypatch):
        backend = _make_async_backend()
        backend._reconnect = AsyncMock(return_value=True)
        error = _transient_error()
        attempts = []

        async def fake_execute(self, sql, params=None, *, options=None):
            attempts.append(sql)
            raise error

        monkeypatch.setattr(AsyncExecutionMixin, "execute", fake_execute)

        with pytest.raises(OperationalError) as exc_info:
            await backend.execute("CALL do_work()", max_retries=2)

        assert exc_info.value is error
        assert len(attempts) == 1
        backend._reconnect.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retry_with_the_opt_in(self, monkeypatch):
        backend = _make_async_backend(options={"retry_on_transient": True})
        backend._reconnect = AsyncMock(return_value=True)
        attempts = []

        async def fake_execute(self, sql, params=None, *, options=None):
            attempts.append(sql)
            if len(attempts) == 1:
                raise _transient_error()
            return QueryResult(affected_rows=1, duration=0.0)

        monkeypatch.setattr(AsyncExecutionMixin, "execute", fake_execute)

        result = await backend.execute("INSERT INTO t VALUES (1)", max_retries=1)

        assert result.affected_rows == 1
        assert len(attempts) == 2
        backend._reconnect.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_no_retry_inside_a_transaction_even_with_the_opt_in(self, monkeypatch):
        backend = _make_async_backend(options={"retry_on_transient": True})
        backend._transaction_manager = _AsyncManager(is_active=True)
        backend._reconnect = AsyncMock(return_value=True)
        error = _transient_error()
        attempts = []

        async def fake_execute(self, sql, params=None, *, options=None):
            attempts.append(sql)
            raise error

        monkeypatch.setattr(AsyncExecutionMixin, "execute", fake_execute)

        with pytest.raises(OperationalError) as exc_info:
            await backend.execute("INSERT INTO t VALUES (1)", max_retries=2)

        assert exc_info.value is error
        assert len(attempts) == 1
        backend._reconnect.assert_not_awaited()


class TestDisconnectClearsState:
    """A failed rollback must not leave the dead connection installed."""

    def test_disconnect_clears_connection_after_rollback_failure(self):
        backend = _make_backend()
        connection = _DeadConnection()
        manager = _Manager(is_active=True, rollback_error=RuntimeError("session is gone"))
        backend._connection = connection
        backend._transaction_manager = manager
        backend._cursor = object()

        backend.disconnect()

        assert manager.rollback_calls == 1
        assert connection.closed is True
        assert backend._connection is None
        assert backend._cursor is None
        assert backend._transaction_manager is None

    def test_disconnect_without_connection_still_clears_the_manager(self):
        backend = _make_backend()
        backend._transaction_manager = _Manager()
        backend._cursor = object()

        backend.disconnect()

        assert backend._transaction_manager is None
        assert backend._cursor is None


class TestAsyncDisconnectClearsState:
    """Async counterpart of the disconnect contract."""

    @pytest.mark.asyncio
    async def test_disconnect_clears_connection_after_rollback_failure(self):
        backend = _make_async_backend()
        connection = _AsyncDeadConnection()
        manager = _AsyncManager(is_active=True, rollback_error=RuntimeError("session is gone"))
        backend._connection = connection
        backend._transaction_manager = manager
        backend._cursor = object()

        await backend.disconnect()

        assert manager.rollback_calls == 1
        assert connection.closed is True
        assert backend._connection is None
        assert backend._cursor is None
        assert backend._transaction_manager is None


class TestReconnectKeepsTheManager:
    """Discarding the manager would erase the failed state auto-commit reads."""

    def test_reconnect_keeps_the_transaction_manager(self, monkeypatch):
        backend = _make_backend()
        manager = _Manager()
        backend._transaction_manager = manager
        backend._connection = _LiveConnection()
        new_connection = _LiveConnection()

        def fake_connect():
            backend._connection = new_connection

        monkeypatch.setattr(backend, "connect", fake_connect)

        assert backend._reconnect() is True
        assert backend._transaction_manager is manager
        assert backend._connection is new_connection

    @pytest.mark.asyncio
    async def test_async_reconnect_keeps_the_transaction_manager(self, monkeypatch):
        backend = _make_async_backend()
        manager = _AsyncManager()
        backend._transaction_manager = manager
        backend._connection = _AsyncLiveConnection()
        new_connection = _AsyncLiveConnection()

        async def fake_connect_locked():
            backend._connection = new_connection

        monkeypatch.setattr(backend, "_connect_locked", fake_connect_locked)

        assert await backend._reconnect() is True
        assert backend._transaction_manager is manager
        assert backend._connection is new_connection


class TestFailedTransactionBlocksAutoCommit:
    """The backend must not bypass the core FAILED-state check."""

    def test_failed_transaction_blocks_auto_commit(self):
        backend = _make_backend()
        connection = _LiveConnection()
        manager = _Manager(is_active=False)
        manager.is_failed = True
        backend._connection = connection
        backend._transaction_manager = manager

        with pytest.raises(TransactionError):
            backend._handle_auto_commit_if_needed()

        assert connection.commit_calls == 0

    @pytest.mark.asyncio
    async def test_async_failed_transaction_blocks_auto_commit(self):
        backend = _make_async_backend()
        connection = _AsyncLiveConnection()
        manager = _AsyncManager(is_active=False)
        manager.is_failed = True
        backend._connection = connection
        backend._transaction_manager = manager

        with pytest.raises(TransactionError):
            await backend._handle_auto_commit_if_needed()

        assert connection.commit_calls == 0


class TestConnectionLock:
    """Concurrent connects share one connection."""

    def test_concurrent_connect_opens_one_connection(self, monkeypatch):
        backend = _make_backend()
        opened = []

        def fake_connect(**kwargs):
            # Sleep outside the GIL to widen the race window.
            time.sleep(0.05)
            connection = _LiveConnection()
            opened.append(connection)
            return connection

        monkeypatch.setattr(
            "rhosocial.activerecord.backend.impl.postgres.backend.backend.psycopg.connect",
            fake_connect,
        )

        threads = [threading.Thread(target=backend.connect) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        assert len(opened) == 1
        assert backend._connection is opened[0]

    def test_async_lock_is_created_lazily(self):
        backend = _make_async_backend()

        assert backend._connection_lock is None

    @pytest.mark.asyncio
    async def test_async_lock_is_created_inside_the_running_loop(self):
        backend = _make_async_backend()

        lock = backend._lock()

        assert lock is backend._lock()
