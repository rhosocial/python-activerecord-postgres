# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/concurrency/test_lock_timeout_transaction.py
"""PostgreSQL row-lock failures leave a transaction aborted, not recovered.

Two independent connections share one database. Connection A holds a row with
``SELECT ... FOR UPDATE``; connection B waits on it under a one-second
``lock_timeout``. PostgreSQL reports 55P03 (``lock_not_available``) and marks
B's transaction aborted, so the next statement on that transaction fails with
25P02 (``in_failed_sql_transaction``) until ``ROLLBACK``. The backend must map
55P03 to ``LockError`` and must not roll the caller's transaction back behind
its back: doing so would discard the transaction's earlier writes and let the
next statement report a normal result.

The delete paths are covered too: ``delete(keep_snapshot=True)`` pre-reads the
row with a locking follow-up (``FOLLOW_UP`` / ``BEFORE_WRITE`` / row lock). A
stubbed dialect is used to force that plan even where ``RETURNING`` would
answer immediately. A failed pre-read must surface as ``LockError`` without
fabricating a snapshot or reporting zero affected rows; after rollback and the
lock release, the same delete succeeds.
"""

from typing import ClassVar

import pytest
import pytest_asyncio

from rhosocial.activerecord.base.field_proxy import FieldProxy
from rhosocial.activerecord.backend.errors import DatabaseError, LockError, RecordNotFound
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.backend.suggestion import (
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpLock,
    FollowUpTiming,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
    follow_up_read,
)
from rhosocial.activerecord.field import IntegerPKMixin
from rhosocial.activerecord.model import ActiveRecord, AsyncActiveRecord

DDL = ExecutionOptions(stmt_type=StatementType.DDL)

TABLE = "lock_timeout_rows"
LOCK_TIMEOUT = "1s"
STATEMENT_TIMEOUT = "5s"


class LockTimeoutRow(IntegerPKMixin, ActiveRecord):
    """A writable table with an ordinary integer identity key."""

    @classmethod
    def table_name(cls):
        return TABLE

    c: ClassVar[FieldProxy] = FieldProxy()

    name: str


class AsyncLockTimeoutRow(IntegerPKMixin, AsyncActiveRecord):
    """The asynchronous counterpart of :class:`LockTimeoutRow`."""

    @classmethod
    def table_name(cls):
        return TABLE

    c: ClassVar[FieldProxy] = FieldProxy()

    name: str


def _follow_up_plan() -> DMLReturningSuggestion:
    """The delete plan a backend without DELETE ... RETURNING must follow.

    The row has to be captured before the write, under a row lock, or another
    transaction could replace it between the read and the DELETE.
    """
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.FOLLOW_UP,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.SINGLE,
        consistency=ReturningConsistency.SAME_TRANSACTION,
        follow_up=follow_up_read(
            FollowUpKeySource.PRIMARY_KEY,
            timing=FollowUpTiming.BEFORE_WRITE,
            consistency=ReturningConsistency.SAME_TRANSACTION,
            lock=FollowUpLock.ROW,
        ),
    )


def _arm_bounded_wait(backend) -> None:
    """Make a blocked lock wait fail instead of hanging the test.

    ``lock_timeout`` produces the 55P03 this module is about; the longer
    ``statement_timeout`` is a second fence so a locked query cannot stall CI
    even if the lock timeout is not honoured for some reason.
    """
    backend.execute(f"SET lock_timeout = '{LOCK_TIMEOUT}'")
    backend.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")


def _reset_model_hooks(model_cls) -> None:
    model_cls.__backend__ = None
    model_cls.__connection_config__ = None
    model_cls.__backend_class__ = None


@pytest.fixture
def lock_probe(postgres_backend_single):
    """Bind the model to the fixture backend and provision one row."""
    backend = postgres_backend_single
    backend.execute(f"DROP TABLE IF EXISTS {TABLE}", options=DDL)
    backend.execute(
        f"CREATE TABLE {TABLE} (id SERIAL PRIMARY KEY, name TEXT NOT NULL)",
        options=DDL,
    )
    backend.execute(f"INSERT INTO {TABLE} (name) VALUES (%s)", ("held",))
    row_id = backend.fetch_all(f"SELECT id FROM {TABLE}")[0]["id"]

    LockTimeoutRow.__backend__ = backend
    LockTimeoutRow.__connection_config__ = backend.config
    LockTimeoutRow.__backend_class__ = type(backend)
    _arm_bounded_wait(backend)
    record = LockTimeoutRow.find_one(row_id)
    try:
        yield backend, record
    finally:
        _reset_model_hooks(LockTimeoutRow)
        backend.execute(f"DROP TABLE IF EXISTS {TABLE}", options=DDL)


def _hold_row(backend, row_id: int):
    """Open a transaction on *backend* and take an exclusive row lock."""
    backend.transaction_manager.begin()
    backend.execute(f"SELECT id FROM {TABLE} WHERE id = %s FOR UPDATE", (row_id,))


def _rollback_if_active(backend) -> None:
    if backend.transaction_manager.is_active:
        backend.rollback_transaction()


class TestLockTimeoutMapping:
    def test_for_update_maps_55p03_to_lock_error(self, lock_probe, postgres_control_backend):
        """A blocked ``FOR UPDATE`` is a LockError, never an empty result."""
        backend, record = lock_probe
        _hold_row(postgres_control_backend, record.id)
        try:
            backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError) as info:
                    LockTimeoutRow.query().where(
                        LockTimeoutRow.c.id == record.id
                    ).for_update().all()
            finally:
                _rollback_if_active(backend)
        finally:
            _rollback_if_active(postgres_control_backend)

        error = info.value
        assert not isinstance(error, RecordNotFound)
        assert error.sqlstate == "55P03"
        assert error.driver_code == "55P03"
        assert error.transient is True


class TestAbortedTransaction:
    def test_lock_timeout_leaves_the_transaction_aborted(
        self, lock_probe, postgres_control_backend
    ):
        """55P03 aborts the transaction; the next statement is 25P02."""
        backend, record = lock_probe
        _hold_row(postgres_control_backend, record.id)
        try:
            backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError):
                    LockTimeoutRow.query().where(
                        LockTimeoutRow.c.id == record.id
                    ).for_update().all()

                # No silent rollback: the caller's transaction is still the
                # aborted one PostgreSQL left behind.
                assert backend.transaction_manager.is_active is True
                with pytest.raises(DatabaseError) as aborted:
                    backend.execute("SELECT 1")
                assert aborted.value.sqlstate == "25P02"
            finally:
                _rollback_if_active(backend)
        finally:
            _rollback_if_active(postgres_control_backend)

    def test_after_rollback_the_same_query_succeeds(self, lock_probe, postgres_control_backend):
        """A retry only succeeds once the holder releases the row."""
        backend, record = lock_probe
        _hold_row(postgres_control_backend, record.id)
        try:
            backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError):
                    LockTimeoutRow.query().where(
                        LockTimeoutRow.c.id == record.id
                    ).for_update().all()
            finally:
                _rollback_if_active(backend)
        finally:
            _rollback_if_active(postgres_control_backend)

        rows = LockTimeoutRow.query().where(LockTimeoutRow.c.id == record.id).for_update().all()
        assert [row.id for row in rows] == [record.id]


class TestDeleteFollowUpLockTimeout:
    def test_deleted_snapshot_pre_read_surfaces_the_lock_error(
        self, lock_probe, postgres_control_backend, monkeypatch
    ):
        """A blocked snapshot read fails the delete; nothing is fabricated."""
        backend, record = lock_probe
        row_id = record.id
        monkeypatch.setattr(
            type(backend.dialect),
            "suggest_dml_returning",
            lambda self, request: _follow_up_plan(),
        )

        _hold_row(postgres_control_backend, row_id)
        try:
            backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError) as info:
                    record.delete(keep_snapshot=True)

                # The exception is the whole answer: no zero row count, no
                # partial snapshot, and the record still addresses its row.
                assert info.value.driver_code == "55P03"
                assert info.value.transient is True
                assert record.deleted_snapshot is None
                assert record.id == row_id

                with pytest.raises(DatabaseError) as aborted:
                    backend.execute("SELECT 1")
                assert aborted.value.sqlstate == "25P02"
            finally:
                _rollback_if_active(backend)
        finally:
            _rollback_if_active(postgres_control_backend)

        affected = record.delete(keep_snapshot=True)
        assert affected == 1
        snapshot = record.deleted_snapshot
        assert snapshot is not None
        assert snapshot.primary_key["id"] is not None
        assert snapshot.fields["name"] == "held"


@pytest_asyncio.fixture
async def async_lock_probe(async_postgres_backend_single):
    """Bind the async model to the fixture backend and provision one row."""
    backend = async_postgres_backend_single
    await backend.execute(f"DROP TABLE IF EXISTS {TABLE}", options=DDL)
    await backend.execute(
        f"CREATE TABLE {TABLE} (id SERIAL PRIMARY KEY, name TEXT NOT NULL)",
        options=DDL,
    )
    await backend.execute(f"INSERT INTO {TABLE} (name) VALUES (%s)", ("held",))
    row_id = (await backend.fetch_all(f"SELECT id FROM {TABLE}"))[0]["id"]

    AsyncLockTimeoutRow.__backend__ = backend
    AsyncLockTimeoutRow.__connection_config__ = backend.config
    AsyncLockTimeoutRow.__backend_class__ = type(backend)
    await _arm_bounded_wait_async(backend)
    record = await AsyncLockTimeoutRow.find_one(row_id)
    try:
        yield backend, record
    finally:
        _reset_model_hooks(AsyncLockTimeoutRow)
        await backend.execute(f"DROP TABLE IF EXISTS {TABLE}", options=DDL)


async def _arm_bounded_wait_async(backend) -> None:
    await backend.execute(f"SET lock_timeout = '{LOCK_TIMEOUT}'")
    await backend.execute(f"SET statement_timeout = '{STATEMENT_TIMEOUT}'")


async def _hold_row_async(backend, row_id: int):
    await backend.transaction_manager.begin()
    await backend.execute(f"SELECT id FROM {TABLE} WHERE id = %s FOR UPDATE", (row_id,))


async def _rollback_if_active_async(backend) -> None:
    if backend.transaction_manager.is_active:
        await backend.rollback_transaction()


class TestAsyncLockTimeoutMapping:
    async def test_for_update_maps_55p03_to_lock_error(
        self, async_lock_probe, async_postgres_control_backend
    ):
        """A blocked ``FOR UPDATE`` is a LockError, never an empty result."""
        backend, record = async_lock_probe
        await _hold_row_async(async_postgres_control_backend, record.id)
        try:
            await backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError) as info:
                    await (
                        AsyncLockTimeoutRow.query()
                        .where(AsyncLockTimeoutRow.c.id == record.id)
                        .for_update()
                        .all()
                    )
            finally:
                await _rollback_if_active_async(backend)
        finally:
            await _rollback_if_active_async(async_postgres_control_backend)

        error = info.value
        assert not isinstance(error, RecordNotFound)
        assert error.sqlstate == "55P03"
        assert error.driver_code == "55P03"
        assert error.transient is True


class TestAsyncAbortedTransaction:
    async def test_lock_timeout_leaves_the_transaction_aborted(
        self, async_lock_probe, async_postgres_control_backend
    ):
        """55P03 aborts the transaction; the next statement is 25P02."""
        backend, record = async_lock_probe
        await _hold_row_async(async_postgres_control_backend, record.id)
        try:
            await backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError):
                    await (
                        AsyncLockTimeoutRow.query()
                        .where(AsyncLockTimeoutRow.c.id == record.id)
                        .for_update()
                        .all()
                    )

                assert backend.transaction_manager.is_active is True
                with pytest.raises(DatabaseError) as aborted:
                    await backend.execute("SELECT 1")
                assert aborted.value.sqlstate == "25P02"
            finally:
                await _rollback_if_active_async(backend)
        finally:
            await _rollback_if_active_async(async_postgres_control_backend)


class TestAsyncDeleteFollowUpLockTimeout:
    async def test_deleted_snapshot_pre_read_surfaces_the_lock_error(
        self, async_lock_probe, async_postgres_control_backend, monkeypatch
    ):
        """A blocked snapshot read fails the delete; nothing is fabricated."""
        backend, record = async_lock_probe
        row_id = record.id
        monkeypatch.setattr(
            type(backend.dialect),
            "suggest_dml_returning",
            lambda self, request: _follow_up_plan(),
        )

        await _hold_row_async(async_postgres_control_backend, row_id)
        try:
            await backend.transaction_manager.begin()
            try:
                with pytest.raises(LockError) as info:
                    await record.delete(keep_snapshot=True)

                assert info.value.driver_code == "55P03"
                assert info.value.transient is True
                assert record.deleted_snapshot is None
                assert record.id == row_id

                with pytest.raises(DatabaseError) as aborted:
                    await backend.execute("SELECT 1")
                assert aborted.value.sqlstate == "25P02"
            finally:
                await _rollback_if_active_async(backend)
        finally:
            await _rollback_if_active_async(async_postgres_control_backend)

        affected = await record.delete(keep_snapshot=True)
        assert affected == 1
        snapshot = record.deleted_snapshot
        assert snapshot is not None
        assert snapshot.primary_key["id"] is not None
        assert snapshot.fields["name"] == "held"
