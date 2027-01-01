# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_order_by_nulls.py
from rhosocial.activerecord.backend.expression import Column, OrderByItem
from rhosocial.activerecord.backend.expression.query_parts.query_parts import NullsOrder, SortDirection
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect


def _item(dialect, nulls):
    return OrderByItem(dialect, Column(dialect, "id"), "asc", nulls)


def test_postgres_nulls_ordering_capability_and_default():
    d = PostgresDialect()
    assert d.supports_nulls_first_last() is True
    assert d.default_nulls_order(SortDirection.ASC) == NullsOrder.LAST
    assert d.default_nulls_order(SortDirection.DESC) == NullsOrder.FIRST


def test_postgres_renders_nulls_first_last():
    d = PostgresDialect()
    sql, params = _item(d, "first").to_sql()
    assert sql == '\"id\" ASC NULLS FIRST'
    assert params == ()
    sql, _ = _item(d, "last").to_sql()
    assert sql == '\"id\" ASC NULLS LAST'
