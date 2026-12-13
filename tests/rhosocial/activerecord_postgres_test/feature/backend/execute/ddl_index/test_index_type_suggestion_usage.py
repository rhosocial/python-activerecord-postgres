# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/ddl_index/test_index_type_suggestion_usage.py
"""Each suggested ``USING`` method renders and runs on the live server.

The suggestion reports the access methods this server version accepts, and this
scenario proves the answer is executable: one ``CREATE INDEX`` per reported
method is built from the suggestion, rendered, and run against the live
database. The probe table carries one column per method's default operator
class (jsonb for GIN, point for GiST, text for SP-GiST); the table and its
indexes are dropped afterwards.
"""

from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresCreateIndexExpression,
)
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType

DDL = ExecutionOptions(stmt_type=StatementType.DDL)

_TABLE = "suggested_index_methods"

_SETUP = (
    f"DROP TABLE IF EXISTS {_TABLE} CASCADE",
    f"""CREATE TABLE {_TABLE} (
        id  INTEGER,
        doc JSONB,
        tag TEXT,
        pt  POINT
    )""",
)

#: The probe column whose default operator class accepts each access method.
_COLUMN_FOR = {
    "BTREE": "id",
    "HASH": "id",
    "GIN": "doc",
    "GIST": "pt",
    "SPGIST": "tag",
    "BRIN": "id",
}

_NATIVE_METHODS = frozenset(_COLUMN_FOR)


class TestSuggestedIndexTypesExecute:
    def test_every_suggested_method_builds_and_runs(self, postgres_backend_single):
        backend = postgres_backend_single
        dialect = backend.dialect

        suggestion = dialect.suggest_index_types()
        assert set(suggestion.types) == _NATIVE_METHODS

        for stmt in _SETUP:
            backend.execute(stmt, options=DDL)

        created = []
        try:
            for method in suggestion.types:
                index_name = f"{_TABLE}_{method.lower()}"
                expr = PostgresCreateIndexExpression(
                    dialect,
                    Index(dialect, index_name),
                    Table(dialect, _TABLE),
                    [_COLUMN_FOR[method]],
                    index_type=method,
                )
                sql, params = expr.to_sql()
                assert f"USING {method}" in sql
                assert params == ()
                backend.execute(sql, options=DDL)
                created.append(index_name)

            rows = backend.fetch_all(
                "SELECT indexname FROM pg_indexes WHERE tablename = %s",
                (_TABLE,),
            )
            names = {row["indexname"] for row in rows}
            assert names == set(created)
        finally:
            for index_name in created:
                try:
                    backend.execute(f'DROP INDEX IF EXISTS "{index_name}"', options=DDL)
                except Exception:
                    pass
            backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
