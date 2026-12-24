# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/statements/test_ddl_function_trigger_guards.py
"""Offline coverage for the three DDL gaps a consumer had to spell with raw SQL.

Each case here is a rendering contract plus the refusal that keeps a caller from
writing the statement by hand:

* CREATE FUNCTION's attribute block (volatility, null-input behaviour, security,
  parallel safety, ``SET search_path``) -- PostgreSQL-owned, on
  :class:`PostgresCreateFunctionDdlStatement`.
* Conditional DDL: ``CREATE INDEX IF NOT EXISTS`` renders only when the dialect's
  version probe answers yes.
* Trigger lifecycle: ``CREATE OR REPLACE TRIGGER`` (PostgreSQL 14+),
  ``EXECUTE FUNCTION fn(arguments)``, and
  ``DROP TRIGGER [ IF EXISTS ] name ON table [ CASCADE | RESTRICT ]``.

No connection is opened: every assertion renders against a bare
``PostgresDialect``.
"""

import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Function, Index, Table, Trigger
from rhosocial.activerecord.backend.expression.statements import (
    CreateFulltextIndexStatement,
    CreateIndexStatement,
    DDLStatement,
    Executable,
    TriggerEvent,
    TriggerTiming,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresCreateAggregateDdlStatement,
    PostgresCreateExtensionStatement,
    PostgresCreateFunctionDdlStatement,
    PostgresCreateIndexExpression,
    PostgresCreateTriggerStatement,
    PostgresDropAggregateDdlStatement,
    PostgresDropExtensionStatement,
    PostgresDropFunctionDdlStatement,
    PostgresDropTriggerStatement,
    PostgresFunctionNullInput,
    PostgresFunctionParallel,
    PostgresFunctionSecurity,
    PostgresFunctionVolatility,
)
from rhosocial.activerecord.backend.schema import StatementType


@pytest.fixture
def dialect():
    return PostgresDialect((16, 2, 0))


class TestFunctionCharacteristics:
    """The attribute block after RETURNS, one rendered spelling per fact."""

    def test_volatility(self, dialect):
        sql, params = PostgresCreateFunctionDdlStatement(
            dialect,
            "slugify",
            "text",
            "SELECT 1;",
            volatility=PostgresFunctionVolatility.IMMUTABLE,
        ).to_sql()
        assert sql == (
            'CREATE FUNCTION "slugify"() RETURNS text IMMUTABLE '
            "LANGUAGE plpgsql AS $$ SELECT 1; $$"
        )
        assert params == ()

    def test_null_input_strict(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect,
            "f",
            "integer",
            "SELECT 1;",
            null_input=PostgresFunctionNullInput.STRICT,
        ).to_sql()
        assert "RETURNS integer STRICT LANGUAGE" in sql

    def test_null_input_returns_null_on_null_input_is_the_same_clause(self, dialect):
        """Both spellings are one clause; ``STRICT`` is the rendered word."""
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect,
            "f",
            "integer",
            "SELECT 1;",
            null_input="RETURNS NULL ON NULL INPUT",
        ).to_sql()
        assert "RETURNS integer STRICT LANGUAGE" in sql
        assert "RETURNS NULL ON NULL INPUT" not in sql

    def test_null_input_called_on_null_input(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect, "f", "integer", "SELECT 1;", null_input="CALLED ON NULL INPUT"
        ).to_sql()
        assert "RETURNS integer CALLED ON NULL INPUT LANGUAGE" in sql

    def test_security(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect,
            "f",
            "integer",
            "SELECT 1;",
            security=PostgresFunctionSecurity.DEFINER,
        ).to_sql()
        assert "SECURITY DEFINER" in sql

    def test_security_accepts_the_clause_spelling(self, dialect):
        """``SECURITY DEFINER`` is how the documentation writes it."""
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect, "f", "integer", "SELECT 1;", security="SECURITY INVOKER"
        ).to_sql()
        assert "SECURITY INVOKER" in sql

    def test_parallel(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect,
            "f",
            "integer",
            "SELECT 1;",
            parallel=PostgresFunctionParallel.RESTRICTED,
        ).to_sql()
        assert "PARALLEL RESTRICTED" in sql

    def test_search_path(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect, "f", "text", "SELECT 1;", search_path=["cms", "$user", "public"]
        ).to_sql()
        assert 'SET search_path = "cms", "$user", "public"' in sql

    def test_full_attribute_block_in_documented_order(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect,
            "f",
            "text",
            "SELECT 1;",
            schema="cms",
            args=["p_input text"],
            volatility="immutable",
            null_input="strict",
            security="security invoker",
            parallel="safe",
            cost=1.5,
            rows=10,
            search_path=["cms"],
        ).to_sql()
        assert sql == (
            'CREATE FUNCTION "cms"."f"(p_input text) RETURNS text IMMUTABLE STRICT '
            'SECURITY INVOKER PARALLEL SAFE COST 1.5 ROWS 10 SET search_path = "cms" '
            "LANGUAGE plpgsql AS $$ SELECT 1; $$"
        )

    def test_legacy_strict_flag_still_renders(self, dialect):
        sql, _ = PostgresCreateFunctionDdlStatement(
            dialect, "f", "integer", "SELECT 1;", strict=True
        ).to_sql()
        assert "RETURNS integer STRICT LANGUAGE" in sql

    def test_unknown_volatility_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="Unsupported function volatility"):
            PostgresCreateFunctionDdlStatement(
                dialect, "f", "integer", "SELECT 1;", volatility="sometimes"
            )

    def test_unknown_parallel_safety_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="Unsupported function parallel safety"):
            PostgresCreateFunctionDdlStatement(
                dialect, "f", "integer", "SELECT 1;", parallel="eager"
            )

    def test_unknown_security_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="DEFINER"):
            PostgresCreateFunctionDdlStatement(
                dialect, "f", "integer", "SELECT 1;", security="OWNER"
            )

    def test_strict_and_null_input_are_one_fact(self, dialect):
        with pytest.raises(ValueError, match="mutually exclusive"):
            PostgresCreateFunctionDdlStatement(
                dialect,
                "f",
                "integer",
                "SELECT 1;",
                strict=True,
                null_input="STRICT",
            )

    def test_bare_string_search_path_is_refused(self, dialect):
        with pytest.raises(TypeError, match="sequence of schema names"):
            PostgresCreateFunctionDdlStatement(
                dialect, "f", "integer", "SELECT 1;", search_path="public"
            )

    def test_empty_search_path_is_refused(self, dialect):
        with pytest.raises(ValueError, match="at least one schema"):
            PostgresCreateFunctionDdlStatement(dialect, "f", "integer", "SELECT 1;", search_path=[])

    def test_search_path_entry_with_a_separator_is_refused(self, dialect):
        """A comma in an entry would smuggle a second schema into the clause."""
        with pytest.raises(ValueError, match="character that would change"):
            PostgresCreateFunctionDdlStatement(
                dialect, "f", "integer", "SELECT 1;", search_path=["public, cms"]
            )

    def test_search_path_entry_must_be_a_string(self, dialect):
        with pytest.raises(ValueError, match="non-empty strings"):
            PostgresCreateFunctionDdlStatement(
                dialect, "f", "integer", "SELECT 1;", search_path=["public", 7]
            )

    def test_characteristics_are_a_postgres_owned_node(self, dialect):
        """Core's portable node carries none of these fields."""
        from rhosocial.activerecord.backend.expression.statements import (
            CreateFunctionStatement,
        )

        core_node = CreateFunctionStatement(dialect, Function(dialect, "f"))
        assert not hasattr(core_node, "volatility")
        assert not hasattr(core_node, "parallel")
        assert not hasattr(core_node, "search_path")


class TestGuardedIndex:
    """CREATE INDEX IF NOT EXISTS: rendered, and gated on the version probe."""

    def test_create_index_if_not_exists(self, dialect):
        sql, params = PostgresCreateIndexExpression(
            dialect,
            Index(dialect, "idx_articles_slug"),
            Table(dialect, "articles"),
            ["slug"],
            if_not_exists=True,
        ).to_sql()
        assert sql == 'CREATE INDEX IF NOT EXISTS "idx_articles_slug" ON "articles" ("slug")'
        assert params == ()

    def test_create_index_concurrently_if_not_exists(self, dialect):
        sql, _ = PostgresCreateIndexExpression(
            dialect,
            Index(dialect, "idx_articles_slug"),
            Table(dialect, "articles"),
            ["slug"],
            if_not_exists=True,
            concurrent=True,
        ).to_sql()
        assert sql == (
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_articles_slug" ' 'ON "articles" ("slug")'
        )

    def test_generic_core_node_renders_the_clause_too(self, dialect):
        sql, _ = CreateIndexStatement(
            dialect,
            index=Index(dialect, "idx_articles_slug"),
            table=Table(dialect, "articles"),
            columns=["slug"],
            if_not_exists=True,
        ).to_sql()
        assert sql.startswith('CREATE INDEX IF NOT EXISTS "idx_articles_slug" ON "articles"')

    def test_if_not_exists_below_9_5_is_refused(self):
        """The clause arrived in PostgreSQL 9.5; the dialect refuses by name."""
        dialect = PostgresDialect((9, 4, 0))
        with pytest.raises(UnsupportedFeatureError, match="CREATE INDEX IF NOT EXISTS"):
            CreateIndexStatement(
                dialect,
                index=Index(dialect, "idx"),
                table=Table(dialect, "t"),
                columns=["a"],
                if_not_exists=True,
            ).to_sql()

    def test_fulltext_if_not_exists_below_9_5_is_refused(self):
        dialect = PostgresDialect((9, 4, 0))
        with pytest.raises(UnsupportedFeatureError, match="CREATE INDEX IF NOT EXISTS"):
            CreateFulltextIndexStatement(
                dialect,
                index=Index(dialect, "idx_ft"),
                table=Table(dialect, "t"),
                columns=["body"],
                if_not_exists=True,
            ).to_sql()

    def test_drop_index_if_exists_renders(self, dialect):
        """The recoverable half of the guard: DROP INDEX IF EXISTS."""
        from rhosocial.activerecord.backend.expression.statements import (
            DropIndexStatement,
        )

        sql, _ = DropIndexStatement(
            dialect, index=Index(dialect, "idx_articles_slug"), if_exists=True
        ).to_sql()
        assert sql == 'DROP INDEX IF EXISTS "idx_articles_slug"'


class TestTriggerLifecycle:
    """CREATE OR REPLACE, function arguments, and the table-scoped drop."""

    def test_create_trigger_or_replace(self, dialect):
        sql, params = PostgresCreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "audit_orders"),
            table=Table(dialect, "orders"),
            timing=TriggerTiming.AFTER,
            events=[TriggerEvent.INSERT],
            function=Function(dialect, "log_change"),
            or_replace=True,
        ).to_sql()
        assert sql == (
            'CREATE OR REPLACE TRIGGER "audit_orders" AFTER INSERT ON "orders" '
            'FOR EACH ROW EXECUTE FUNCTION "log_change"()'
        )
        assert params == ()

    def test_create_trigger_or_replace_below_14_is_refused(self):
        dialect = PostgresDialect((13, 0, 0))
        with pytest.raises(UnsupportedFeatureError, match="CREATE OR REPLACE TRIGGER"):
            PostgresCreateTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "x"),
                timing=TriggerTiming.AFTER,
                events=[TriggerEvent.INSERT],
                function=Function(dialect, "f"),
                or_replace=True,
            ).to_sql()

    def test_execute_function_arguments_are_escaped_literals(self, dialect):
        sql, params = PostgresCreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "audit_orders"),
            table=Table(dialect, "orders"),
            timing=TriggerTiming.AFTER,
            events=[TriggerEvent.INSERT, TriggerEvent.UPDATE],
            function=Function(dialect, "log_change"),
            execute_arguments=["orders", "it's"],
        ).to_sql()
        assert "EXECUTE FUNCTION \"log_change\"('orders', 'it''s')" in sql
        assert params == ()

    def test_execute_function_without_arguments(self, dialect):
        sql, _ = PostgresCreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "t"),
            table=Table(dialect, "orders"),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.UPDATE],
            function=Function(dialect, "f"),
        ).to_sql()
        assert sql.endswith('EXECUTE FUNCTION "f"()')

    def test_create_trigger_if_not_exists_is_refused(self, dialect):
        with pytest.raises(ValueError, match="no CREATE TRIGGER IF NOT EXISTS"):
            PostgresCreateTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "orders"),
                timing=TriggerTiming.BEFORE,
                events=[TriggerEvent.UPDATE],
                function=Function(dialect, "f"),
                if_not_exists=True,
            ).to_sql()

    def test_body_shaped_trigger_is_refused(self, dialect):
        """PostgreSQL triggers execute a function; a statement body is not it."""
        with pytest.raises(UnsupportedFeatureError, match="function"):
            PostgresCreateTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "orders"),
                timing=TriggerTiming.BEFORE,
                events=[TriggerEvent.UPDATE],
                function=None,
                body=[],
            ).to_sql()

    def test_arguments_with_a_body_are_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="function-executing trigger"):
            PostgresCreateTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "orders"),
                timing=TriggerTiming.BEFORE,
                events=[TriggerEvent.UPDATE],
                function=None,
                body=[],
                execute_arguments=["a"],
            )

    def test_bare_string_arguments_are_refused_at_construction(self, dialect):
        with pytest.raises(TypeError, match="sequence of strings"):
            PostgresCreateTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "orders"),
                timing=TriggerTiming.BEFORE,
                events=[TriggerEvent.UPDATE],
                function=Function(dialect, "f"),
                execute_arguments="a",
            )

    def test_non_string_argument_is_refused_at_construction(self, dialect):
        with pytest.raises(ValueError, match="literal"):
            PostgresCreateTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "orders"),
                timing=TriggerTiming.BEFORE,
                events=[TriggerEvent.UPDATE],
                function=Function(dialect, "f"),
                execute_arguments=[1],
            )

    def test_drop_trigger_if_exists_on_table(self, dialect):
        sql, params = PostgresDropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "audit_orders"),
            table=Table(dialect, "orders"),
            if_exists=True,
        ).to_sql()
        assert sql == 'DROP TRIGGER IF EXISTS "audit_orders" ON "orders"'
        assert params == ()

    def test_drop_trigger_cascade_and_restrict(self, dialect):
        sql, _ = PostgresDropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "t"),
            table=Table(dialect, "orders"),
            cascade=True,
        ).to_sql()
        assert sql == 'DROP TRIGGER "t" ON "orders" CASCADE'
        sql, _ = PostgresDropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "t"),
            table=Table(dialect, "orders"),
            restrict=True,
        ).to_sql()
        assert sql == 'DROP TRIGGER "t" ON "orders" RESTRICT'

    def test_drop_trigger_cascade_and_restrict_are_one_clause(self, dialect):
        with pytest.raises(ValueError, match="mutually exclusive"):
            PostgresDropTriggerStatement(
                dialect,
                trigger=Trigger(dialect, "t"),
                table=Table(dialect, "orders"),
                cascade=True,
                restrict=True,
            )

    def test_drop_trigger_without_table_is_refused(self, dialect):
        """PostgreSQL's grammar has no trigger-only DROP TRIGGER."""
        with pytest.raises(ValueError, match="DROP TRIGGER requires a table"):
            PostgresDropTriggerStatement(
                dialect, trigger=Trigger(dialect, "t"), if_exists=True
            ).to_sql()

    def test_core_drop_trigger_without_table_is_refused_too(self, dialect):
        from rhosocial.activerecord.backend.expression.statements import (
            DropTriggerStatement,
        )

        with pytest.raises(ValueError, match="DROP TRIGGER requires a table"):
            DropTriggerStatement(dialect, trigger=Trigger(dialect, "t")).to_sql()

    def test_core_drop_trigger_with_table_still_renders(self, dialect):
        from rhosocial.activerecord.backend.expression.statements import (
            DropTriggerStatement,
        )

        sql, _ = DropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, "t"),
            table=Table(dialect, "orders"),
            if_exists=True,
        ).to_sql()
        assert sql == 'DROP TRIGGER IF EXISTS "t" ON "orders"'

    def test_trigger_or_replace_probe_tracks_the_version(self):
        assert PostgresDialect((13, 0, 0)).supports_trigger_or_replace() is False
        assert PostgresDialect((14, 0, 0)).supports_trigger_or_replace() is True
        assert PostgresDialect((18, 0, 0)).supports_trigger_or_replace() is True


class TestDdlStatementFamily:
    """A standalone statement satisfies ``Executable``; a clause does not.

    The named-expression CLI runs an expression because the operator named it,
    and it can only do that when the node reports a statement type. The
    PostgreSQL-owned nodes in this module are statements, so they declare the
    DDL family instead of staying bare expressions the CLI reports as clauses.
    """

    def test_routine_statements_are_executable_ddl(self, dialect):
        nodes = (
            PostgresCreateFunctionDdlStatement(dialect, "f", "integer", "SELECT 1;"),
            PostgresDropFunctionDdlStatement(dialect, "f"),
            PostgresCreateAggregateDdlStatement(dialect, "a", "f", "integer"),
            PostgresDropAggregateDdlStatement(dialect, "a", "integer"),
        )
        for node in nodes:
            assert isinstance(node, DDLStatement), type(node).__name__
            assert isinstance(node, Executable), type(node).__name__
            assert node.statement_type is StatementType.DDL, type(node).__name__

    def test_extension_statements_are_executable_ddl(self, dialect):
        nodes = (
            PostgresCreateExtensionStatement(dialect, "pg_trgm"),
            PostgresDropExtensionStatement(dialect, "pg_trgm"),
        )
        for node in nodes:
            assert isinstance(node, DDLStatement), type(node).__name__
            assert isinstance(node, Executable), type(node).__name__
            assert node.statement_type is StatementType.DDL, type(node).__name__
