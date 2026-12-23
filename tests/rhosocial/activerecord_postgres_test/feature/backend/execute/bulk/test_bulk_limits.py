# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/bulk/test_bulk_limits.py
"""A PostgreSQL bulk statement is capped by the parameter budget it declares.

The real limit is far above any batch a test could afford to send, so these
tests replace the dialect's answer with a small one and watch where the rows
are split. The bulk operations then still run against a live server: the keys
and the delete snapshots have to arrive even when the rows travel in several
statements.
"""

from typing import ClassVar

import pytest
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.backend.suggestion import BatchLimitsSuggestion, BatchOperationKind
from rhosocial.activerecord.base.field_proxy import FieldProxy
from rhosocial.activerecord.field import IntegerPKMixin
from rhosocial.activerecord.model import ActiveRecord

CREATE_TABLE = (
    "CREATE TABLE batch_limits_record ("
    "id SERIAL PRIMARY KEY, "
    "name TEXT NOT NULL, "
    "value INTEGER"
    ")"
)


class BatchLimitsRecord(IntegerPKMixin, ActiveRecord):
    @classmethod
    def table_name(cls) -> str:
        return "batch_limits_record"

    c: ClassVar[FieldProxy] = FieldProxy()

    name: str
    value: int = 0


@pytest.fixture
def limits_model(postgres_backend_single):
    backend = postgres_backend_single
    ddl = ExecutionOptions(stmt_type=StatementType.DDL)
    backend.execute("DROP TABLE IF EXISTS batch_limits_record", options=ddl)
    backend.execute(CREATE_TABLE, options=ddl)
    BatchLimitsRecord.configure(backend.config, PostgresBackend)
    try:
        yield BatchLimitsRecord
    finally:
        backend.execute("DROP TABLE IF EXISTS batch_limits_record", options=ddl)
        BatchLimitsRecord.backend().disconnect()


def _stub_limits(monkeypatch, model, limits, requests=None):
    """Answer the parameter budget, recording every request it is asked."""

    def stub(self, request=None):
        if requests is not None:
            requests.append(request)
        return limits

    monkeypatch.setattr(type(model.backend().dialect), "suggest_batch_limits", stub)


def _batch_sizing_requests(requests):
    """The batch-sizing asks, without the statement-scale advisories.

    The execution boundary also asks for limits with only the rendered
    ``sql_length`` known; those carry no operation and are not what a bulk
    operation decides its chunking with.
    """
    return [request for request in requests if request is not None and request.sql_length is None]


class TestBulkCreateChunking:
    def test_rows_are_chunked_at_the_parameter_limit(self, limits_model, monkeypatch):
        requests = []
        _stub_limits(monkeypatch, limits_model, BatchLimitsSuggestion(max_parameters=99), requests)

        calls = []
        backend = limits_model.backend()
        original = backend.bulk_insert

        def counting(options):
            calls.append(len(options.rows))
            return original(options)

        monkeypatch.setattr(backend, "bulk_insert", counting)

        records = [limits_model(name=f"row-{i}", value=i) for i in range(100)]
        limits_model.bulk_create(records)

        # Two columns per row (the generated id is not sent), 99 parameters:
        # 49 rows per statement.
        assert calls == [49, 49, 2]
        sizing = _batch_sizing_requests(requests)
        assert sizing, "bulk_create never asked for a batch size"
        assert all(request.operation is BatchOperationKind.INSERT for request in sizing)
        assert all(record.id is not None for record in records)
        assert [record.id for record in records] == list(range(1, 101))


class TestBulkDeleteChunking:
    def test_chunks_keep_one_snapshot_per_record(self, limits_model, monkeypatch):
        requests = []
        _stub_limits(monkeypatch, limits_model, BatchLimitsSuggestion(max_parameters=2), requests)

        backend = limits_model.backend()
        calls = []
        original = backend.delete

        def counting(options):
            calls.append(1)
            return original(options)

        monkeypatch.setattr(backend, "delete", counting)

        records = [limits_model(name=f"row-{i}", value=i) for i in range(5)]
        for record in records:
            record.save()

        affected = limits_model.bulk_delete(records, keep_snapshot=True)

        assert affected == 5
        assert len(calls) == 3  # two rows per statement, then one
        sizing = _batch_sizing_requests(requests)
        assert sizing, "bulk_delete never asked for a batch size"
        assert all(request.operation is BatchOperationKind.DELETE for request in sizing)
        assert all(record.deleted_snapshot is not None for record in records)
        assert [record.deleted_snapshot.fields["name"] for record in records] == [
            f"row-{i}" for i in range(5)
        ]
