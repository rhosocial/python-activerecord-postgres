# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/partition/test_partition_default_statement.py
"""Offline coverage for the DEFAULT (catch-all) partition form.

PostgreSQL's synopsis for the catch-all child is
``CREATE TABLE child PARTITION OF parent DEFAULT``
(``sql-createtable.html``, "Creating a Default Partition"). These tests pin the
typed spelling (``is_default=True``), the older ``partition_values={"default":
True}`` spelling it replaces, the construction-time refusals that keep the two
from disagreeing, and the named-expression helper a CLI resolves it through.

No connection is opened.
"""

import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression_registry import ExpressionSerializer
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression_registry import (
    POSTGRES_EXPRESSION_REGISTRY,
)
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement,
)
from rhosocial.activerecord.backend.impl.postgres.named_expressions.partition import (
    create_default_partition,
)


@pytest.fixture
def dialect():
    return PostgresDialect((14, 0, 0))


class TestDefaultPartitionStatement:
    """The typed flag is the DEFAULT clause, and it is the whole clause."""

    def test_default_partition_renders(self, dialect):
        sql, params = PostgresCreatePartitionStatement(
            dialect,
            partition_name="articles_default",
            parent_table="articles",
            partition_type="LIST",
            is_default=True,
        ).to_sql()
        assert sql == 'CREATE TABLE "articles_default" PARTITION OF "articles" DEFAULT'
        assert params == ()

    def test_default_partition_needs_no_partition_values(self, dialect):
        """``partition_values`` is optional, so the DEFAULT form is first-class."""
        assert (
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_default",
                parent_table="orders",
                partition_type="RANGE",
                is_default=True,
            ).partition_values
            == {}
        )

    def test_default_partition_with_schema_and_if_not_exists(self, dialect):
        sql, _ = PostgresCreatePartitionStatement(
            dialect,
            partition_name="orders_default",
            parent_table="orders",
            partition_type="RANGE",
            schema="cms",
            if_not_exists=True,
            is_default=True,
        ).to_sql()
        assert sql == (
            'CREATE TABLE IF NOT EXISTS "cms"."orders_default" '
            'PARTITION OF "cms"."orders" DEFAULT'
        )

    def test_legacy_dict_spelling_still_renders_the_same_sql(self, dialect):
        legacy, _ = PostgresCreatePartitionStatement(
            dialect,
            partition_name="orders_default",
            parent_table="orders",
            partition_type="LIST",
            partition_values={"default": True},
        ).to_sql()
        typed, _ = PostgresCreatePartitionStatement(
            dialect,
            partition_name="orders_default",
            parent_table="orders",
            partition_type="LIST",
            is_default=True,
        ).to_sql()
        assert legacy == typed

    def test_default_partition_carries_no_for_values_clause(self, dialect):
        sql, _ = PostgresCreatePartitionStatement(
            dialect,
            partition_name="orders_default",
            parent_table="orders",
            partition_type="RANGE",
            is_default=True,
        ).to_sql()
        assert "FOR VALUES" not in sql
        assert sql.endswith(" DEFAULT")

    def test_default_with_bounds_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="carries no FOR VALUES bounds"):
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_default",
                parent_table="orders",
                partition_type="RANGE",
                partition_values={"from": "2024-01-01", "to": "2025-01-01"},
                is_default=True,
            )

    def test_default_with_list_values_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="carries no FOR VALUES bounds"):
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_default",
                parent_table="orders",
                partition_type="LIST",
                partition_values={"values": ["active"]},
                is_default=True,
            )

    def test_default_on_hash_parent_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="HASH partitions cannot use DEFAULT"):
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_shard",
                parent_table="orders",
                partition_type="HASH",
                is_default=True,
            )

    def test_two_spellings_of_the_clause_are_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="mutually exclusive"):
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_default",
                parent_table="orders",
                partition_type="LIST",
                partition_values={"default": True},
                is_default=True,
            )

    def test_default_flag_must_be_a_bool(self, dialect):
        with pytest.raises(TypeError, match="is_default must be a bool"):
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_default",
                parent_table="orders",
                partition_type="LIST",
                is_default="yes",
            )

    def test_default_partition_below_11_is_refused(self):
        dialect = PostgresDialect((10, 0, 0))
        with pytest.raises(UnsupportedFeatureError, match="DEFAULT partition"):
            PostgresCreatePartitionStatement(
                dialect,
                partition_name="orders_default",
                parent_table="orders",
                partition_type="LIST",
                is_default=True,
            ).to_sql()

    def test_non_default_bounds_still_render(self, dialect):
        """The bounds forms are untouched by the new flag."""
        sql, _ = PostgresCreatePartitionStatement(
            dialect,
            partition_name="orders_2024",
            parent_table="orders",
            partition_type="RANGE",
            partition_values={"from": "2024-01-01", "to": "2025-01-01"},
        ).to_sql()
        assert sql == (
            'CREATE TABLE "orders_2024" PARTITION OF "orders" '
            "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"
        )

    def test_default_flag_round_trips_through_the_registry(self, dialect):
        node = PostgresCreatePartitionStatement(
            dialect,
            partition_name="orders_default",
            parent_table="orders",
            partition_type="LIST",
            is_default=True,
        )
        serializer = ExpressionSerializer()
        spec = serializer.serialize(node)
        assert spec["kind"] == "postgres_create_partition_statement"
        assert spec["params"]["is_default"] is True
        rebuilt = serializer.deserialize(spec, registry=POSTGRES_EXPRESSION_REGISTRY)
        assert type(rebuilt) is PostgresCreatePartitionStatement
        assert rebuilt.is_default is True


class TestDefaultPartitionNamedExpression:
    """Consumers resolve partitions through named expressions; so must this."""

    def test_create_default_partition_renders(self, dialect):
        sql, params = create_default_partition(dialect, "documents").to_sql()
        assert sql == 'CREATE TABLE "documents_default" PARTITION OF "documents" DEFAULT'
        assert params == ()

    def test_parent_strategy_is_named_and_not_rendered(self, dialect):
        sql, _ = create_default_partition(dialect, "documents", partition_type="range").to_sql()
        assert sql == 'CREATE TABLE "documents_default" PARTITION OF "documents" DEFAULT'

    def test_explicit_name_and_schema_are_honoured(self, dialect):
        sql, _ = create_default_partition(
            dialect, "documents", schema="cms", partition_name="documents_misc"
        ).to_sql()
        assert sql == ('CREATE TABLE "cms"."documents_misc" PARTITION OF "cms"."documents" DEFAULT')

    def test_parent_schema_may_differ_from_the_child_schema(self, dialect):
        sql, _ = create_default_partition(
            dialect, "documents", schema="cms", parent_schema="public"
        ).to_sql()
        assert 'PARTITION OF "public"."documents" DEFAULT' in sql

    def test_hash_parent_is_refused(self, dialect):
        with pytest.raises(ValueError, match="RANGE or LIST"):
            create_default_partition(dialect, "documents", partition_type="HASH")

    def test_unknown_strategy_is_refused(self, dialect):
        with pytest.raises(ValueError, match="RANGE or LIST"):
            create_default_partition(dialect, "documents", partition_type="WHATEVER")

    def test_named_expression_is_discoverable(self, dialect):
        """The resolver finds callables whose first parameter is ``dialect``."""
        from rhosocial.activerecord.backend.named_expression import (
            list_named_expressions_in_module,
        )

        module = "rhosocial.activerecord.backend.impl.postgres.named_expressions.partition"
        listed = list_named_expressions_in_module(module, dialect)
        assert "create_default_partition" in {entry["name"] for entry in listed}

    def test_named_expression_resolves_and_renders(self, dialect):
        """A consumer reaches the typed node through the resolver, not SQL text."""
        from rhosocial.activerecord.backend.named_expression import (
            NamedExpressionResolver,
        )

        resolver = NamedExpressionResolver(
            "rhosocial.activerecord.backend.impl.postgres.named_expressions."
            "partition.create_default_partition"
        ).load()
        node = resolver.execute(dialect, {"parent_table": "documents"})
        assert type(node) is PostgresCreatePartitionStatement
        sql, _ = node.to_sql()
        assert sql == 'CREATE TABLE "documents_default" PARTITION OF "documents" DEFAULT'
