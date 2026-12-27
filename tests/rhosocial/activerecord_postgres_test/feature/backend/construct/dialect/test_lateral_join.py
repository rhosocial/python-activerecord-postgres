# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_lateral_join.py
"""LATERAL is a PostgreSQL 9.3+ table source.

The source carries no join phrase; the join around it is a ``JoinClause``.
A dialect built without a version cannot answer the version probe, so it
refuses rather than guess; rendering tests attach ``(17, 0, 0)``.
"""
import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import Column, QueryStatement, Subquery
from rhosocial.activerecord.backend.expression.query_parts import JoinClause, JoinType
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.expression.sources.query_sources import LateralExpression
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect


@pytest.fixture
def dialect() -> PostgresDialect:
    return PostgresDialect(version=(17, 0, 0))


def test_lateral_probe_follows_version():
    assert PostgresDialect(version=(9, 2, 0)).supports_lateral_join() is False
    assert PostgresDialect(version=(9, 3, 0)).supports_lateral_join() is True


def test_lateral_without_version_is_refused():
    """No version, no answer: the probe answers False and rendering refuses."""
    dialect = PostgresDialect()
    lateral = LateralExpression(
        dialect, Subquery(dialect, "SELECT 1"), alias="w"
    )

    with pytest.raises(UnsupportedFeatureError, match="LATERAL"):
        lateral.to_sql()


def test_lateral_joined_with_cross_join_renders_the_join(dialect: PostgresDialect):
    lateral = LateralExpression(
        dialect, Subquery(dialect, "SELECT item_id FROM order_items WHERE order_id = orders.id"), alias="items"
    )
    join = JoinClause(
        dialect,
        left_table=NamedRelationRef(dialect, Table(dialect, "orders"), alias="o"),
        right_table=lateral,
        join_type=JoinType.CROSS,
    )

    sql, params = join.to_sql()

    assert sql == (
        '"orders" AS "o" CROSS JOIN LATERAL '
        '(SELECT item_id FROM order_items WHERE order_id = orders.id) AS "items"'
    )
    assert params == ()


def test_lateral_after_base_source_in_from_list(dialect: PostgresDialect):
    lateral = LateralExpression(
        dialect, Subquery(dialect, "SELECT COUNT(*) AS n FROM orders WHERE user_id = users.id"), alias="stats"
    )
    base = NamedRelationRef(dialect, Table(dialect, "users"), alias="u")
    query = QueryStatement(dialect, select=[Column(dialect, "n", table="stats")], from_=[base, lateral])

    sql, params = query.to_sql()

    assert sql == (
        'SELECT "stats"."n" FROM "users" AS "u", '
        'LATERAL (SELECT COUNT(*) AS n FROM orders WHERE user_id = users.id) AS "stats"'
    )
    assert params == ()


def test_lateral_sole_from_source_is_refused(dialect: PostgresDialect):
    lateral = LateralExpression(dialect, Subquery(dialect, "SELECT 1"), alias="w")
    query = QueryStatement(dialect, select=[Column(dialect, "id")], from_=lateral)

    with pytest.raises(ValueError, match="LATERAL"):
        query.to_sql()


def test_lateral_first_in_from_list_is_refused(dialect: PostgresDialect):
    lateral = LateralExpression(dialect, Subquery(dialect, "SELECT 1"), alias="w")
    base = NamedRelationRef(dialect, Table(dialect, "users"))
    query = QueryStatement(dialect, select=[Column(dialect, "id")], from_=[lateral, base])

    with pytest.raises(ValueError, match="LATERAL"):
        query.to_sql()
