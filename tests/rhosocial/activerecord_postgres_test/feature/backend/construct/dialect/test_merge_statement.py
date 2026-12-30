# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_merge_statement.py
"""Tests for PostgreSQL's MERGE formatter.

PostgreSQL 15 introduced MERGE with ``DO NOTHING`` in every branch;
``WHEN NOT MATCHED BY SOURCE`` arrived in 17. The shared formatter is used,
with the version gates answering for each part. Pure construction -- no
database.

Every case builds its ``MergeStatement`` and ``MergeAction`` nodes at the use
site: a test that went through a helper would hide which node it exercises.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    MergeAction,
    MergeActionType,
    MergeStatement,
    Parameter,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect


class TestPostgresMergeCapabilities:
    def test_merge_arrived_in_15(self):
        assert PostgresDialect((14, 0, 0)).supports_merge_statement() is False
        assert PostgresDialect((15, 0, 0)).supports_merge_statement() is True

    def test_do_nothing_arrived_with_the_statement(self):
        assert PostgresDialect((16, 0, 0)).supports_merge_do_nothing() is True
        assert PostgresDialect((14, 0, 0)).supports_merge_do_nothing() is False

    def test_by_source_arrived_in_17(self):
        assert PostgresDialect((16, 0, 0)).supports_merge_when_not_matched_by_source() is False
        assert PostgresDialect((17, 0, 0)).supports_merge_when_not_matched_by_source() is True


class TestPostgresMergeRendering:
    def test_matched_update_with_condition(self):
        dialect = PostgresDialect((15, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "src")},
                    condition=ComparisonPredicate(
                        dialect, ">", Column(dialect, "qty", "src"), Parameter(dialect, 0)
                    ),
                )
            ],
        )
        sql, params = statement.to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            'WHEN MATCHED AND "src"."qty" > %s THEN UPDATE SET "name" = "src"."name"'
        )
        assert params == (0,)

    def test_matched_delete(self):
        dialect = PostgresDialect((15, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_matched=[MergeAction(dialect, MergeActionType.DELETE)],
        )
        sql, params = statement.to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            "WHEN MATCHED THEN DELETE"
        )
        assert params == ()

    def test_not_matched_insert(self):
        dialect = PostgresDialect((15, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_not_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.INSERT,
                    assignments={
                        "id": Column(dialect, "id", "src"),
                        "name": Column(dialect, "name", "src"),
                    },
                )
            ],
        )
        sql, params = statement.to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            'WHEN NOT MATCHED THEN INSERT ("id", "name") VALUES ("src"."id", "src"."name")'
        )
        assert params == ()

    def test_do_nothing_in_both_branches(self):
        dialect = PostgresDialect((15, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_matched=[MergeAction(dialect, MergeActionType.DO_NOTHING)],
            when_not_matched=[MergeAction(dialect, MergeActionType.DO_NOTHING)],
        )
        sql, params = statement.to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            "WHEN MATCHED THEN DO NOTHING "
            "WHEN NOT MATCHED THEN DO NOTHING"
        )
        assert params == ()

    def test_by_source_at_17(self):
        dialect = PostgresDialect((17, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_not_matched_by_source=[MergeAction(dialect, MergeActionType.DELETE)],
        )
        sql, params = statement.to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            "WHEN NOT MATCHED BY SOURCE THEN DELETE"
        )
        assert params == ()


class TestPostgresMergeRefusals:
    def test_merge_before_15_raises(self):
        dialect = PostgresDialect((14, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_matched=[MergeAction(dialect, MergeActionType.DELETE)],
        )
        with pytest.raises(UnsupportedFeatureError, match="does not support merge statement"):
            statement.to_sql()

    def test_by_source_before_17_raises(self):
        dialect = PostgresDialect((16, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_not_matched_by_source=[MergeAction(dialect, MergeActionType.DELETE)],
        )
        with pytest.raises(UnsupportedFeatureError, match="no WHEN NOT MATCHED BY SOURCE"):
            statement.to_sql()

    def test_matched_insert_is_refused(self):
        dialect = PostgresDialect((15, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.INSERT,
                    assignments={"id": Column(dialect, "id", "src")},
                )
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="WHEN MATCHED branch accepts only"):
            statement.to_sql()

    def test_not_matched_update_is_refused(self):
        dialect = PostgresDialect((15, 0, 0))
        statement = MergeStatement(
            dialect,
            target_table=Table(dialect, "tgt"),
            source=NamedRelationRef(dialect, Table(dialect, "src")),
            on_condition=ComparisonPredicate(
                dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
            ),
            when_not_matched=[
                MergeAction(
                    dialect,
                    MergeActionType.UPDATE,
                    assignments={"name": Column(dialect, "name", "src")},
                )
            ],
        )
        with pytest.raises(UnsupportedFeatureError, match="WHEN NOT MATCHED branch accepts only"):
            statement.to_sql()
