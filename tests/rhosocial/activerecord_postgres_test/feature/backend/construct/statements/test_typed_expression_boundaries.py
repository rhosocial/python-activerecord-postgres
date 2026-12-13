# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/statements/test_typed_expression_boundaries.py
"""Construction-level regression tests for this backend's typed expression boundaries."""

import re

import pytest

from rhosocial.activerecord.backend.expression import (
    BaseExpression,
    Column,
    FunctionCall,
    Parameter,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresPartitionValue,
)
from rhosocial.activerecord.backend.impl.postgres.functions.pgroonga import pgroonga_score
from rhosocial.activerecord.backend.impl.postgres.functions.pgvector import vector_cosine_similarity


class _UnregisteredValue(BaseExpression):
    """Test double for a node that cannot be replayed in a DDL position."""

    REGISTER_BY_DEFAULT = False

    @property
    def format_method(self):
        return "format_identifier_expression"

    def to_sql(self):
        return "untrusted", ()


def test_pgroonga_score_renders_unquoted_system_columns():
    sql, params = pgroonga_score(PostgresDialect()).to_sql()
    assert sql == "PGROONGA_SCORE(tableoid, ctid)"
    assert params == ()


def test_pgvector_cosine_similarity_keeps_grouping_and_params():
    d = PostgresDialect()
    sql, params = vector_cosine_similarity(d, Column(d, "embedding"), [1.0, 0.0, 0.0]).to_sql()
    # The grouped distance must stay inside the subtraction's right operand.
    assert re.search(r"^%s - \(.*<=>", sql)
    assert "<=>" in sql
    assert params
    assert not re.search(r"^%s - [^()]*<=>", sql)


def test_partition_value_rejects_unregistered_node_by_capability():
    d = PostgresDialect(version=(14, 0, 0))
    with pytest.raises(TypeError, match="typed, alias-free"):
        PostgresPartitionValue(d, _UnregisteredValue(d))


def test_partition_value_rejects_aliased_typed_node():
    d = PostgresDialect(version=(14, 0, 0))
    with pytest.raises(ValueError, match="must not have aliases"):
        PostgresPartitionValue(d, FunctionCall(d, "DATE", niladic=True).as_("x"))


@pytest.mark.parametrize(
    "factory",
    [
        lambda d: Column(d, "created_at"),
        lambda d: FunctionCall(d, "DATE", Parameter(d, "2024-01-01", inline=True)),
    ],
)
def test_partition_value_accepts_typed_nodes(factory):
    d = PostgresDialect(version=(14, 0, 0))
    sql, params = PostgresPartitionValue(d, factory(d)).to_sql()
    assert sql
    assert params == ()
