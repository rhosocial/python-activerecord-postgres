# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/query/test_postgres_explain_default_json.py
"""``Model.query().explain()`` default-resolves to PostgreSQL's JSON format.

When the caller names no format, ``ExplainOptions.resolve`` asks the dialect
for its recommendation. PostgreSQL answers JSON, and the capability switch
``supports_explain_format_json`` is on, so the rendered SQL carries
``FORMAT JSON`` and the live server returns a structured plan row.
"""

from typing import ClassVar

import pytest

from rhosocial.activerecord.backend.expression.statements import ExplainFormat
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.base.field_proxy import FieldProxy
from rhosocial.activerecord.field import IntegerPKMixin
from rhosocial.activerecord.model import ActiveRecord

DDL = ExecutionOptions(stmt_type=StatementType.DDL)

_TABLE = "explain_default_json_record"


class ExplainDefaultJsonRecord(IntegerPKMixin, ActiveRecord):
    """A one-column model whose EXPLAIN plan is cheap to produce."""

    @classmethod
    def table_name(cls) -> str:
        return _TABLE

    c: ClassVar[FieldProxy] = FieldProxy()

    name: str


@pytest.fixture
def explain_model(postgres_backend_single):
    backend = postgres_backend_single
    backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
    backend.execute(
        f"CREATE TABLE {_TABLE} (id SERIAL PRIMARY KEY, name TEXT NOT NULL)",
        options=DDL,
    )
    ExplainDefaultJsonRecord.configure(backend.config, PostgresBackend)
    try:
        yield ExplainDefaultJsonRecord
    finally:
        backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
        ExplainDefaultJsonRecord.backend().disconnect()


class TestExplainDefaultFormat:
    def test_the_adapted_dialect_recommends_json(self, explain_model):
        dialect = explain_model.backend().dialect
        assert dialect.suggest_explain_format().format == "JSON"
        assert dialect.supports_explain_format_json() is True

    def test_query_explain_renders_format_json_and_returns_rows(self, explain_model, monkeypatch):
        model = explain_model
        backend = model.backend()
        captured = []
        original = backend.fetch_all

        def capturing(sql, params=None, **kwargs):
            captured.append(sql)
            return original(sql, params, **kwargs)

        monkeypatch.setattr(backend, "fetch_all", capturing)

        plan = model.query().explain().aggregate()

        assert captured, "the query never reached the backend"
        assert "FORMAT JSON" in captured[0]
        assert isinstance(plan, list)
        assert plan, "EXPLAIN returned no plan rows"
        assert isinstance(plan[0], dict)

    def test_an_explicit_text_format_is_honoured(self, explain_model, monkeypatch):
        model = explain_model
        backend = model.backend()
        captured = []
        original = backend.fetch_all

        def capturing(sql, params=None, **kwargs):
            captured.append(sql)
            return original(sql, params, **kwargs)

        monkeypatch.setattr(backend, "fetch_all", capturing)

        model.query().explain(format=ExplainFormat.TEXT).aggregate()

        assert "FORMAT TEXT" in captured[0]
