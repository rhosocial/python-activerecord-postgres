# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/mixins/test_index_pg.py
"""Unit tests for PostgreSQL index mixin.

Tests for:
- PostgresIndexMixin feature detection
- Format REINDEX statement
- Format CREATE INDEX with PostgreSQL-specific options
- Format DROP INDEX with CONCURRENTLY
- Format ALTER INDEX
- PostgreSQL-specific IndexObjectSupport protocol methods
- CreateIndexStatement / DropIndexStatement / PostgresAlterIndexStatement
"""
import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.expression.statements.ddl_alter import (
    AddIndexAction,
    DropIndexAction,
)
from rhosocial.activerecord.backend.expression.statements.ddl_table import IndexDefinition

from rhosocial.activerecord.backend.expression.statements.ddl_index import (
    CreateFulltextIndexStatement,
    CreateIndexStatement,
    DropFulltextIndexStatement,
    DropIndexStatement,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.functions import create_index_pg
from rhosocial.activerecord.backend.impl.postgres.mixins.ddl.index import PostgresIndexMixin
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresAlterIndexStatement,
    PostgresAlterIndexActionType,
    PostgresReindexStatement,
    PostgresCreateIndexExpression,
)


class TestIndexFeatureDetection:
    """Test index feature detection methods."""

    def test_supports_safe_hash_index_pg9(self):
        """PostgreSQL 9.5 does not support safe hash index."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_safe_hash_index() is False

    def test_supports_safe_hash_index_pg10(self):
        """PostgreSQL 10 supports safe hash index."""
        dialect = PostgresDialect((10, 0, 0))
        assert dialect.supports_safe_hash_index() is True

    def test_supports_parallel_create_index_pg10(self):
        """PostgreSQL 10 does not support parallel CREATE INDEX."""
        dialect = PostgresDialect((10, 0, 0))
        assert dialect.supports_parallel_create_index() is False

    def test_supports_parallel_create_index_pg11(self):
        """PostgreSQL 11 supports parallel CREATE INDEX."""
        dialect = PostgresDialect((11, 0, 0))
        assert dialect.supports_parallel_create_index() is True

    def test_supports_gist_include_pg11(self):
        """PostgreSQL 11 does not support GiST INCLUDE."""
        dialect = PostgresDialect((11, 0, 0))
        assert dialect.supports_gist_include() is False

    def test_supports_gist_include_pg12(self):
        """PostgreSQL 12 supports GiST INCLUDE."""
        dialect = PostgresDialect((12, 0, 0))
        assert dialect.supports_gist_include() is True

    def test_supports_reindex_concurrently_pg11(self):
        """PostgreSQL 11 does not support REINDEX CONCURRENTLY."""
        dialect = PostgresDialect((11, 0, 0))
        assert dialect.supports_reindex_concurrently() is False

    def test_supports_reindex_concurrently_pg12(self):
        """PostgreSQL 12 supports REINDEX CONCURRENTLY."""
        dialect = PostgresDialect((12, 0, 0))
        assert dialect.supports_reindex_concurrently() is True

    def test_supports_btree_deduplication_pg12(self):
        """PostgreSQL 12 does not support B-tree deduplication."""
        dialect = PostgresDialect((12, 0, 0))
        assert dialect.supports_btree_deduplication() is False

    def test_supports_btree_deduplication_pg13(self):
        """PostgreSQL 13 supports B-tree deduplication."""
        dialect = PostgresDialect((13, 0, 0))
        assert dialect.supports_btree_deduplication() is True

    def test_supports_brin_multivalue_pg13(self):
        """PostgreSQL 13 does not support BRIN multivalue."""
        dialect = PostgresDialect((13, 0, 0))
        assert dialect.supports_brin_multivalue() is False

    def test_supports_brin_multivalue_pg14(self):
        """PostgreSQL 14 supports BRIN multivalue."""
        dialect = PostgresDialect((14, 0, 0))
        assert dialect.supports_brin_multivalue() is True

    def test_supports_brin_bloom_pg13(self):
        """PostgreSQL 13 does not support BRIN bloom."""
        dialect = PostgresDialect((13, 0, 0))
        assert dialect.supports_brin_bloom() is False

    def test_supports_brin_bloom_pg14(self):
        """PostgreSQL 14 supports BRIN bloom."""
        dialect = PostgresDialect((14, 0, 0))
        assert dialect.supports_brin_bloom() is True

    def test_supports_spgist_include_pg13(self):
        """PostgreSQL 13 does not support SP-GiST INCLUDE."""
        dialect = PostgresDialect((13, 0, 0))
        assert dialect.supports_spgist_include() is False

    def test_supports_spgist_include_pg14(self):
        """PostgreSQL 14 supports SP-GiST INCLUDE."""
        dialect = PostgresDialect((14, 0, 0))
        assert dialect.supports_spgist_include() is True


class TestFormatReindexStatement:
    """Test REINDEX statement formatting."""

    def test_reindex_index_basic(self):
        """Test basic REINDEX INDEX."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INDEX",
            name="idx_users_email"
        )
        sql, params = expr.to_sql()
        assert 'REINDEX INDEX "idx_users_email"' in sql
        assert params == ()

    def test_reindex_table(self):
        """Test REINDEX TABLE."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="TABLE",
            name="users"
        )
        sql, params = expr.to_sql()
        assert 'REINDEX TABLE "users"' in sql

    def test_reindex_schema(self):
        """Test REINDEX SCHEMA."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="SCHEMA",
            name="public"
        )
        sql, params = expr.to_sql()
        assert 'REINDEX SCHEMA "public"' in sql

    def test_reindex_database(self):
        """Test REINDEX DATABASE."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="DATABASE",
            name="mydb"
        )
        sql, params = expr.to_sql()
        assert 'REINDEX DATABASE "mydb"' in sql

    def test_reindex_system(self):
        """Test REINDEX SYSTEM."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="SYSTEM",
            name="mydb"
        )
        sql, params = expr.to_sql()
        assert 'REINDEX SYSTEM "mydb"' in sql

    def test_reindex_invalid_target_type(self):
        """Test REINDEX with invalid target type."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INVALID",
            name="test"
        )
        with pytest.raises(ValueError, match="Invalid target_type"):
            expr.to_sql()

    def test_reindex_concurrently_pg11_raises_error(self):
        """REINDEX CONCURRENTLY should raise error on PostgreSQL 11."""
        dialect = PostgresDialect((11, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INDEX",
            name="idx_test",
            concurrently=True
        )
        with pytest.raises(ValueError, match="requires PostgreSQL 12"):
            expr.to_sql()

    def test_reindex_concurrently_pg12(self):
        """Test REINDEX CONCURRENTLY on PostgreSQL 12."""
        dialect = PostgresDialect((12, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INDEX",
            name="idx_test",
            concurrently=True
        )
        sql, params = expr.to_sql()
        assert 'REINDEX CONCURRENTLY INDEX "idx_test"' in sql

    def test_reindex_with_tablespace(self):
        """Test REINDEX with TABLESPACE."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INDEX",
            name="idx_test",
            tablespace="pg_fast"
        )
        sql, params = expr.to_sql()
        assert 'TABLESPACE "pg_fast"' in sql

    def test_reindex_verbose(self):
        """Test REINDEX VERBOSE."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INDEX",
            name="idx_test",
            verbose=True
        )
        sql, params = expr.to_sql()
        assert "VERBOSE" in sql

    def test_reindex_with_schema(self):
        """Test REINDEX with schema."""
        dialect = PostgresDialect((14, 0, 0))
        expr = PostgresReindexStatement(
            dialect,
            target_type="INDEX",
            name="idx_test",
            schema="public"
        )
        sql, params = expr.to_sql()
        assert '"public"' in sql


class TestFormatCreateIndexPgStatement:
    """Test CREATE INDEX with PostgreSQL-specific options."""

    def test_create_index_basic(self):
        """Test basic CREATE INDEX."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_users_email",
            table_name="users",
            columns=["email"]
        ).to_sql()
        assert 'CREATE INDEX "idx_users_email"' in sql
        assert 'ON "users" USING btree ("email")' in sql

    def test_create_unique_index(self):
        """Test CREATE UNIQUE INDEX."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_users_email",
            table_name="users",
            columns=["email"],
            unique=True
        ).to_sql()
        assert "CREATE UNIQUE INDEX" in sql

    def test_create_index_with_type(self):
        """Test CREATE INDEX with specific type."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_users_email",
            table_name="users",
            columns=["email"],
            index_type="hash"
        ).to_sql()
        assert "USING hash" in sql

    def test_create_index_invalid_type(self):
        """Test CREATE INDEX with invalid type."""
        dialect = PostgresDialect((14, 0, 0))
        with pytest.raises(ValueError, match="Invalid index_type"):
            create_index_pg(dialect, 
                index_name="idx_test",
                table_name="users",
                columns=["email"],
                index_type="invalid"
            ).to_sql()

    def test_create_index_concurrently_pg10_raises_error(self):
        """CREATE INDEX CONCURRENTLY should raise error on PostgreSQL 10."""
        dialect = PostgresDialect((10, 0, 0))
        with pytest.raises(ValueError, match="requires PostgreSQL 11"):
            create_index_pg(dialect, 
                index_name="idx_test",
                table_name="users",
                columns=["email"],
                concurrently=True
            ).to_sql()

    def test_create_index_concurrently_pg11(self):
        """Test CREATE INDEX CONCURRENTLY on PostgreSQL 11."""
        dialect = PostgresDialect((11, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_test",
            table_name="users",
            columns=["email"],
            concurrently=True
        ).to_sql()
        assert "CREATE INDEX CONCURRENTLY" in sql

    def test_create_index_if_not_exists(self):
        """Test CREATE INDEX IF NOT EXISTS."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_test",
            table_name="users",
            columns=["email"],
            if_not_exists=True
        ).to_sql()
        assert "CREATE INDEX IF NOT EXISTS" in sql

    def test_create_index_with_include(self):
        """Test CREATE INDEX with INCLUDE clause."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_test",
            table_name="users",
            columns=["email"],
            include_columns=["name", "created_at"]
        ).to_sql()
        assert 'INCLUDE ("name", "created_at")' in sql

    def test_create_index_with_include_gist_pg11_raises_error(self):
        """CREATE INDEX GiST with INCLUDE should raise error on PostgreSQL 11."""
        dialect = PostgresDialect((11, 0, 0))
        with pytest.raises(ValueError, match="INCLUDE for GiST indexes requires PostgreSQL 12"):
            create_index_pg(dialect, 
                index_name="idx_test",
                table_name="users",
                columns=["location"],
                index_type="gist",
                include_columns=["name"]
            ).to_sql()

    def test_create_index_with_include_spgist_pg13_raises_error(self):
        """CREATE INDEX SP-GiST with INCLUDE should raise error on PostgreSQL 13."""
        dialect = PostgresDialect((13, 0, 0))
        with pytest.raises(ValueError, match="INCLUDE for SP-GiST indexes requires PostgreSQL 14"):
            create_index_pg(dialect, 
                index_name="idx_test",
                table_name="users",
                columns=["location"],
                index_type="spgist",
                include_columns=["name"]
            ).to_sql()

    def test_create_index_with_options(self):
        """Test CREATE INDEX with WITH options."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_test",
            table_name="users",
            columns=["email"],
            with_options={"fillfactor": "80", "deduplicate_items": "on"}
        ).to_sql()
        assert "WITH (fillfactor = 80, deduplicate_items = on)" in sql

    def test_create_index_with_tablespace(self):
        """Test CREATE INDEX with TABLESPACE."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_test",
            table_name="users",
            columns=["email"],
            tablespace="pg_fast"
        ).to_sql()
        assert 'TABLESPACE "pg_fast"' in sql

    def test_create_index_with_where(self):
        """Test CREATE INDEX with WHERE clause (partial index)."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_active_users",
            table_name="users",
            columns=["email"],
            where_clause="active = true"
        ).to_sql()
        assert "WHERE active = true" in sql

    def test_create_index_with_schema(self):
        """CREATE INDEX names the index bare; ON carries the schema."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect,
            index_name="idx_test",
            table_name="users",
            columns=["email"],
            schema="public"
        ).to_sql()
        assert sql == 'CREATE INDEX "idx_test" ON "public"."users" USING btree ("email")'
        assert '"public"."idx_test"' not in sql
        assert params == ()

    def test_create_index_multiple_columns(self):
        """Test CREATE INDEX with multiple columns."""
        dialect = PostgresDialect((14, 0, 0))
        sql, params = create_index_pg(dialect, 
            index_name="idx_test",
            table_name="users",
            columns=["email", "name"]
        ).to_sql()
        assert '("email", "name")' in sql


class TestIndexSupportProtocol:
    """Test IndexObjectSupport protocol methods."""

    def test_supports_create_index(self):
        assert PostgresDialect().supports_create_index() is True

    def test_supports_drop_index(self):
        assert PostgresDialect().supports_drop_index() is True

    def test_supports_unique_index(self):
        assert PostgresDialect().supports_unique_index() is True

    def test_supports_index_if_not_exists(self):
        assert PostgresDialect((9, 5, 0)).supports_index_if_not_exists() is True

    def test_supports_index_if_not_exists_pg94(self):
        assert PostgresDialect((9, 4, 0)).supports_index_if_not_exists() is False

    def test_supports_index_if_exists(self):
        assert PostgresDialect().supports_index_if_exists() is True

    def test_supports_index_type(self):
        d = PostgresDialect()
        assert d.supports_index_type() is True

    def test_supports_partial_index(self):
        d = PostgresDialect()
        assert d.supports_partial_index() is True

    def test_supports_functional_index(self):
        d = PostgresDialect()
        assert d.supports_functional_index() is True

    def test_supports_index_tablespace(self):
        d = PostgresDialect()
        assert d.supports_index_tablespace() is True

    def test_supports_index_include_pg10(self):
        assert PostgresDialect((10, 0, 0)).supports_index_include() is False

    def test_supports_index_include_pg11(self):
        assert PostgresDialect((11, 0, 0)).supports_index_include() is True

    def test_supports_concurrent_index_pg10(self):
        assert PostgresDialect((10, 0, 0)).supports_concurrent_index() is False

    def test_supports_concurrent_index_pg11(self):
        assert PostgresDialect((11, 0, 0)).supports_concurrent_index() is True

    def test_get_supported_index_types(self):
        types = PostgresDialect().get_supported_index_types()
        assert types == ["BTREE", "HASH", "GIST", "GIN", "SPGIST", "BRIN"]


class TestFulltextDdlNotSupportedSearchSupported:
    """PostgreSQL full-text search via tsvector/tsquery, not MySQL-style DDL.

    PostgreSQL does NOT support ``CREATE FULLTEXT INDEX`` (MySQL-style) —
    it uses ``CREATE INDEX ... USING GIN (to_tsvector(...))`` instead.
    However, full-text *search querying* IS supported through
    ``tsvector @@ tsquery`` operators, so the dialect reports
    ``supports_fulltext_search()`` True independently of the DDL capability.
    """

    # --- DDL capability (MySQL-style CREATE FULLTEXT INDEX) ---

    def test_supports_fulltext_index(self):
        assert PostgresDialect().supports_fulltext_index() is False

    def test_supports_fulltext_parser(self):
        assert PostgresDialect().supports_fulltext_parser() is False

    def test_supports_fulltext_query_expansion(self):
        assert PostgresDialect().supports_fulltext_query_expansion() is False

    # --- Query capability (tsvector @@ tsquery) ---

    def test_supports_fulltext_search(self):
        assert PostgresDialect().supports_fulltext_search() is True

    def test_supports_fulltext_boolean_mode(self):
        # to_tsquery() supports &, |, ! — equivalent to MySQL BOOLEAN MODE.
        assert PostgresDialect().supports_fulltext_boolean_mode() is True

    def test_format_fulltext_match_natural_language(self):
        from rhosocial.activerecord.backend.expression.statements.fulltext_match import (
            FulltextMatch,
        )
        dialect = PostgresDialect()
        expr = FulltextMatch(dialect, ["col"], "search")
        sql, params = expr.to_sql()
        assert "to_tsvector" in sql
        assert "plainto_tsquery" in sql
        assert "@@" in sql
        assert params == ("search",)

    def test_format_fulltext_match_boolean(self):
        from rhosocial.activerecord.backend.expression.statements.fulltext_match import (
            FulltextMatch,
        )
        dialect = PostgresDialect()
        expr = FulltextMatch(dialect, ["col"], "a & b", mode="BOOLEAN")
        sql, params = expr.to_sql()
        assert "to_tsvector" in sql
        assert "to_tsquery" in sql
        assert "plainto_tsquery" not in sql
        assert params == ("a & b",)

    def test_format_fulltext_match_phrase(self):
        from rhosocial.activerecord.backend.expression.statements.fulltext_match import (
            FulltextMatch,
        )
        dialect = PostgresDialect()
        expr = FulltextMatch(dialect, ["col"], "cat dog", mode="PHRASE")
        sql, params = expr.to_sql()
        assert "phraseto_tsquery" in sql
        assert "plainto_tsquery" not in sql
        assert params == ("cat dog",)

    def test_format_fulltext_match_unknown_mode_uses_plain(self):
        from rhosocial.activerecord.backend.expression.statements.fulltext_match import (
            FulltextMatch,
        )
        dialect = PostgresDialect()
        expr = FulltextMatch(dialect, ["col"], "search", mode="CUSTOM")
        sql, params = expr.to_sql()
        assert "plainto_tsquery" in sql
        assert params == ("search",)

    def test_format_fulltext_match_multi_column(self):
        from rhosocial.activerecord.backend.expression.statements.fulltext_match import (
            FulltextMatch,
        )
        dialect = PostgresDialect()
        expr = FulltextMatch(dialect, ["a", "b"], "search")
        sql, params = expr.to_sql()
        assert " || " in sql
        assert "to_tsvector" in sql
        assert params == ("search",)

    def test_format_create_fulltext_index_statement_uses_gin(self):
        dialect = PostgresDialect()
        expr = CreateFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft'),
            table=Table(dialect, 'articles'),
            columns=["body"],
        )
        sql, params = expr.to_sql()
        assert sql.startswith("CREATE INDEX")
        assert "USING GIN" in sql
        assert "to_tsvector" in sql
        assert "articles" in sql
        assert params == ()

    def test_format_create_fulltext_index_statement_if_not_exists(self):
        dialect = PostgresDialect()
        expr = CreateFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft'),
            table=Table(dialect, 'articles'),
            columns=["body"],
            if_not_exists=True,
        )
        sql, _ = expr.to_sql()
        assert "IF NOT EXISTS" in sql

    def test_format_create_fulltext_index_statement_multi_column(self):
        dialect = PostgresDialect()
        expr = CreateFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft'),
            table=Table(dialect, 'articles'),
            columns=["title", "body"],
        )
        sql, _ = expr.to_sql()
        assert " || " in sql
        assert "to_tsvector" in sql
        assert "title" in sql and "body" in sql

    def test_format_create_fulltext_index_statement_keeps_index_bare(self):
        dialect = PostgresDialect()
        expr = CreateFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft', schema_name='x'),
            table=Table(dialect, 'articles', schema_name='x'),
            columns=["body"],
        )
        sql, params = expr.to_sql()
        assert sql.startswith('CREATE INDEX "idx_ft" ON "x"."articles" USING GIN')
        assert '"x"."idx_ft"' not in sql
        assert params == ()

    def test_format_drop_fulltext_index_statement_keeps_schema(self):
        dialect = PostgresDialect()
        expr = DropFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft', schema_name='x'),
            table=Table(dialect, 'articles', schema_name='x'),
        )
        sql, params = expr.to_sql()
        assert sql == 'DROP INDEX "x"."idx_ft"'
        assert params == ()

    def test_format_drop_fulltext_index_statement(self):
        dialect = PostgresDialect()
        expr = DropFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft'),
            table=Table(dialect, 'articles'),
        )
        sql, _ = expr.to_sql()
        assert sql.startswith("DROP INDEX")
        assert "idx_ft" in sql

    def test_format_drop_fulltext_index_statement_if_exists(self):
        dialect = PostgresDialect()
        expr = DropFulltextIndexStatement(
            dialect,
            index=Index(dialect, 'idx_ft'),
            table=Table(dialect, 'articles'),
            if_exists=True,
        )
        sql, _ = expr.to_sql()
        assert "IF EXISTS" in sql


class TestCreateIndexExpression:
    """Test CreateIndexStatement with NULLS NOT DISTINCT."""

    def test_basic_create(self):
        d = PostgresDialect((15, 0, 0))
        expr = CreateIndexStatement(d, Index(d, 'idx_test'), Table(d, 't'), ["a"])
        sql, _ = expr.to_sql()
        assert sql == 'CREATE INDEX "idx_test" ON "t" ("a")'

    def test_unique(self):
        d = PostgresDialect((15, 0, 0))
        expr = CreateIndexStatement(d, Index(d, 'idx_u'), Table(d, 't'), ["a"], unique=True)
        sql, _ = expr.to_sql()
        assert sql == 'CREATE UNIQUE INDEX "idx_u" ON "t" ("a")'

    def test_nulls_not_distinct(self):
        d = PostgresDialect((15, 0, 0))
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_u'), Table(d, 't'), ["a"], unique=True, nulls_not_distinct=True
        )
        sql, _ = expr.to_sql()
        assert sql == 'CREATE UNIQUE INDEX "idx_u" ON "t" ("a") NULLS NOT DISTINCT'

    def test_nulls_not_distinct_pg14_raises(self):
        d = PostgresDialect((14, 0, 0))
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_u'), Table(d, 't'), ["a"], unique=True, nulls_not_distinct=True
        )
        with pytest.raises(ValueError, match="NULLS NOT DISTINCT requires PostgreSQL 15"):
            expr.to_sql()

    def test_nulls_not_distinct_non_unique_raises(self):
        d = PostgresDialect((15, 0, 0))
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_u'), Table(d, 't'), ["a"], unique=False, nulls_not_distinct=True
        )
        with pytest.raises(ValueError, match="NULLS NOT DISTINCT is only valid for UNIQUE"):
            expr.to_sql()

    def test_concurrent_and_nulls_not_distinct_pg15_raises(self):
        d = PostgresDialect((15, 0, 0))
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_u'), Table(d, 't'), ["a"],
            unique=True, concurrent=True, nulls_not_distinct=True,
        )
        with pytest.raises(ValueError, match="CONCURRENTLY.*NULLS NOT DISTINCT.*PostgreSQL 16"):
            expr.to_sql()

    def test_concurrent_and_nulls_not_distinct_pg16(self):
        d = PostgresDialect((16, 0, 0))
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_u'), Table(d, 't'), ["a"],
            unique=True, concurrent=True, nulls_not_distinct=True,
        )
        sql, _ = expr.to_sql()
        assert "NULLS NOT DISTINCT" in sql
        assert "CONCURRENTLY" in sql

    def test_same_schema_index_is_rendered_bare(self):
        """CREATE INDEX puts the schema on ON <table>, not on the index name."""
        d = PostgresDialect((15, 0, 0))
        expr = CreateIndexStatement(
            d,
            Index(d, 'idx_test', schema_name='x'),
            Table(d, 't', schema_name='x'),
            ["a"],
        )
        sql, params = expr.to_sql()
        assert sql == 'CREATE INDEX "idx_test" ON "x"."t" ("a")'
        assert params == ()

    def test_mismatched_index_schema_is_refused(self):
        d = PostgresDialect((15, 0, 0))
        expr = CreateIndexStatement(
            d,
            Index(d, 'idx_test', schema_name='other'),
            Table(d, 't', schema_name='x'),
            ["a"],
        )
        with pytest.raises(UnsupportedFeatureError) as excinfo:
            expr.to_sql()
        assert "schema-qualified index name in CREATE INDEX" in str(excinfo.value)
        assert excinfo.value.suggestion is not None
        assert "name the index bare; its schema is the table's" in excinfo.value.suggestion

    def test_supports_create_index_schema_qualification_is_false(self):
        d = PostgresDialect((15, 0, 0))
        assert d.supports_create_index_schema_qualification() is False


class TestDropIndexExpression:
    """Test DropIndexStatement with CONCURRENTLY."""

    def test_basic_drop(self):
        d = PostgresDialect((18, 0, 0))
        expr = DropIndexStatement(d, Index(d, 'idx_test'))
        sql, _ = expr.to_sql()
        assert sql == 'DROP INDEX "idx_test"'

    def test_drop_if_exists(self):
        d = PostgresDialect((18, 0, 0))
        expr = DropIndexStatement(d, Index(d, 'idx_test'), if_exists=True)
        sql, _ = expr.to_sql()
        assert sql == 'DROP INDEX IF EXISTS "idx_test"'

    def test_drop_concurrently(self):
        d = PostgresDialect((18, 0, 0))
        expr = DropIndexStatement(d, Index(d, 'idx_test'), concurrent=True)
        sql, _ = expr.to_sql()
        assert sql == 'DROP INDEX CONCURRENTLY "idx_test"'

    def test_drop_concurrently_pg17_raises(self):
        d = PostgresDialect((17, 0, 0))
        expr = DropIndexStatement(d, Index(d, 'idx_test'), concurrent=True)
        with pytest.raises(ValueError, match="DROP INDEX CONCURRENTLY requires PostgreSQL 18"):
            expr.to_sql()

    def test_drop_concurrently_if_exists(self):
        d = PostgresDialect((18, 0, 0))
        expr = DropIndexStatement(d, Index(d, 'idx_test'), if_exists=True, concurrent=True)
        sql, _ = expr.to_sql()
        assert sql == 'DROP INDEX CONCURRENTLY IF EXISTS "idx_test"'

    def test_drop_keeps_the_index_schema(self):
        """DROP INDEX does accept the schema-qualified index name."""
        d = PostgresDialect((18, 0, 0))
        expr = DropIndexStatement(d, Index(d, 'idx_test', schema_name='x'))
        sql, params = expr.to_sql()
        assert sql == 'DROP INDEX "x"."idx_test"'
        assert params == ()


class TestPostgresAlterIndexExpression:
    """Test PostgresAlterIndexStatement for all action types."""

    def test_rename_to(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.RENAME_TO, new_name="idx_new"
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX "idx_old" RENAME TO "idx_new"'

    def test_rename_to_if_exists(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.RENAME_TO,
            new_name="idx_new", if_exists=True,
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX IF EXISTS "idx_old" RENAME TO "idx_new"'

    def test_rename_to_missing_name_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.RENAME_TO
        )
        with pytest.raises(ValueError, match="new_name is required"):
            expr.to_sql()

    def test_set_tablespace(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.SET_TABLESPACE,
            tablespace="fast_ts",
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX "idx_old" SET TABLESPACE "fast_ts"'

    def test_set_storage_parameters(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.SET_STORAGE_PARAMETERS,
            storage_parameters={"fillfactor": 70},
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX "idx_old" SET (fillfactor = 70)'

    def test_set_storage_parameters_multiple(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.SET_STORAGE_PARAMETERS,
            storage_parameters={"fillfactor": 70, "deduplicate_items": "off"},
        )
        sql, _ = expr.to_sql()
        assert "fillfactor = 70" in sql
        assert "deduplicate_items = off" in sql

    def test_reset_storage_parameters(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.RESET_STORAGE_PARAMETERS,
            storage_parameters={"fillfactor": 70},
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX "idx_old" RESET (fillfactor)'

    def test_alter_column_statistics(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx_old", PostgresAlterIndexActionType.ALTER_COLUMN_STATISTICS,
            column_number=1, statistics_target=100,
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX "idx_old" ALTER COLUMN 1 SET STATISTICS 100'

    def test_all_in_tablespace(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "", PostgresAlterIndexActionType.ALL_IN_TABLESPACE,
            source_tablespace="old_ts", target_tablespace="new_ts",
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX ALL IN TABLESPACE "old_ts" SET TABLESPACE "new_ts"'

    def test_all_in_tablespace_nowait(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "", PostgresAlterIndexActionType.ALL_IN_TABLESPACE,
            source_tablespace="old_ts", target_tablespace="new_ts", nowait=True,
        )
        sql, _ = expr.to_sql()
        assert sql == 'ALTER INDEX ALL IN TABLESPACE "old_ts" SET TABLESPACE "new_ts" NOWAIT'


class TestFormatAddDropIndexAction:
    """Test format_add/drop_index_action raise UnsupportedFeatureError for PostgreSQL."""

    def test_format_add_index_action_raises(self):
        d = PostgresDialect()
        add = AddIndexAction(d, index=IndexDefinition(d, name="idx_test", columns=["a"]))
        with pytest.raises(UnsupportedFeatureError, match="ALTER TABLE ADD INDEX"):
            add.to_sql()

    def test_format_drop_index_action_raises(self):
        d = PostgresDialect()
        drop = DropIndexAction(d, index=Index(d, "idx_test"))
        with pytest.raises(UnsupportedFeatureError, match="ALTER TABLE DROP INDEX"):
            drop.to_sql()


class TestDialectIndexSupport:
    """Test the 5 PostgresDialect-level index support methods (B1–B5)."""

    def test_supports_create_index(self):
        assert PostgresDialect().supports_create_index() is True

    def test_supports_drop_index(self):
        assert PostgresDialect().supports_drop_index() is True

    def test_supports_unique_index(self):
        assert PostgresDialect().supports_unique_index() is True

    def test_supports_index_if_not_exists(self):
        assert PostgresDialect((15, 0, 0)).supports_index_if_not_exists() is True

    def test_supports_index_if_exists(self):
        assert PostgresDialect().supports_index_if_exists() is True


class TestCreateIndexExpressionAllOptions:
    """Expand CREATE INDEX expression coverage — all remaining options."""

    def test_concurrent(self):
        d = PostgresDialect((11, 0, 0))
        expr = CreateIndexStatement(d, Index(d, 'idx_c'), Table(d, 't'), ["a"], concurrent=True)
        sql, _ = expr.to_sql()
        assert "CONCURRENTLY" in sql

    def test_concurrent_pg10_raises(self):
        d = PostgresDialect((10, 0, 0))
        expr = CreateIndexStatement(d, Index(d, 'idx_c'), Table(d, 't'), ["a"], concurrent=True)
        with pytest.raises(ValueError, match="CONCURRENTLY requires PostgreSQL 11"):
            expr.to_sql()

    def test_if_not_exists(self):
        d = PostgresDialect()
        expr = CreateIndexStatement(d, Index(d, 'idx_t'), Table(d, 't'), ["a"], if_not_exists=True)
        sql, _ = expr.to_sql()
        assert "IF NOT EXISTS" in sql

    def test_index_type(self):
        d = PostgresDialect()
        expr = CreateIndexStatement(d, Index(d, 'idx_h'), Table(d, 't'), ["a"], index_type="hash")
        sql, _ = expr.to_sql()
        assert "USING hash" in sql

    def test_include(self):
        d = PostgresDialect((12, 0, 0))
        expr = CreateIndexStatement(
            d, Index(d, 'idx_i'), Table(d, 't'), ["a"], include=["b", "c"]
        )
        sql, _ = expr.to_sql()
        assert 'INCLUDE ("b", "c")' in sql

    def test_tablespace(self):
        d = PostgresDialect()
        expr = CreateIndexStatement(
            d, Index(d, 'idx_t'), Table(d, 't'), ["a"], tablespace="fast_ts"
        )
        sql, _ = expr.to_sql()
        assert 'TABLESPACE "fast_ts"' in sql

    def test_where(self):
        d = PostgresDialect()
        from rhosocial.activerecord.backend.expression import Parameter
        from rhosocial.activerecord.backend.expression import Column
        from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
        expr = CreateIndexStatement(
            d, Index(d, 'idx_w'), Table(d, 't'), ["a"],
            where=ComparisonPredicate(d, "=", Column(d, "status"), Parameter(d, 1)),
        )
        sql, params = expr.to_sql()
        assert "WHERE" in sql
        assert "%s" in sql
        assert params == (1,)

    def test_with_options(self):
        d = PostgresDialect()
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_w'), Table(d, 't'), ["a"],
            with_options={"fillfactor": 70},
        )
        sql, _ = expr.to_sql()
        assert "WITH (fillfactor = 70)" in sql

    def test_opclasses(self):
        d = PostgresDialect()
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_o'), Table(d, 't'), ["a", "b"],
            opclasses={"a": "text_pattern_ops"},
        )
        sql, _ = expr.to_sql()
        assert '"a" text_pattern_ops' in sql
        assert '"b"' in sql

    def test_expression_opclass(self):
        """An operator class can be bound to a functional index column."""
        from rhosocial.activerecord.backend.expression import Column, Parameter
        from rhosocial.activerecord.backend.expression.operators import ArithmeticOperation

        d = PostgresDialect()
        expr_col = ArithmeticOperation(
            d, "add", Column(d, "a"), Parameter(d, 1, inline=True)
        )
        expr = PostgresCreateIndexExpression(
            d, Index(d, 'idx_e'), Table(d, 't'), [expr_col],
            index_type="GIN",
            expression_opclasses=[(expr_col, "jsonb_path_ops")],
        )
        sql, params = expr.to_sql()
        assert "USING GIN" in sql
        assert "jsonb_path_ops" in sql
        assert params == ()

    def test_expression_column_with_params_is_refused(self):
        """A bind parameter in an index expression cannot execute on the server."""
        from rhosocial.activerecord.backend.expression import Column, Parameter
        from rhosocial.activerecord.backend.expression.operators import ArithmeticOperation

        d = PostgresDialect()
        expr_col = ArithmeticOperation(d, "add", Column(d, "a"), Parameter(d, 1))
        expr = CreateIndexStatement(d, Index(d, 'idx_p'), Table(d, 't'), [expr_col])
        with pytest.raises(ValueError, match="bind parameters"):
            expr.to_sql()


class TestFormatCreateIndexPgStatementWhereExpression:
    """Test format_create_index_pg_statement where_clause as ToSQLProtocol."""

    def test_where_expression(self):
        d = PostgresDialect()
        from rhosocial.activerecord.backend.expression import Column, Parameter
        from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
        sql, params = create_index_pg(d, 
            index_name="idx_active",
            table_name="users",
            columns=["email"],
            where_clause=ComparisonPredicate(d, "=", Column(d, "status"), Parameter(d, 1)),
        ).to_sql()
        assert "WHERE" in sql
        assert params == (1,)


class TestPostgresAlterIndexExpressionErrorPaths:
    """Test error paths in ALTER INDEX operations."""

    def test_all_in_tablespace_missing_source_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "", PostgresAlterIndexActionType.ALL_IN_TABLESPACE,
            target_tablespace="new_ts",
        )
        with pytest.raises(ValueError, match="source_tablespace"):
            expr.to_sql()

    def test_all_in_tablespace_missing_target_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "", PostgresAlterIndexActionType.ALL_IN_TABLESPACE,
            source_tablespace="old_ts",
        )
        with pytest.raises(ValueError, match="target_tablespace"):
            expr.to_sql()

    def test_set_tablespace_missing_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx", PostgresAlterIndexActionType.SET_TABLESPACE,
        )
        with pytest.raises(ValueError, match="tablespace is required"):
            expr.to_sql()

    def test_set_storage_params_missing_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx", PostgresAlterIndexActionType.SET_STORAGE_PARAMETERS,
        )
        with pytest.raises(ValueError, match="storage_parameters"):
            expr.to_sql()

    def test_reset_storage_params_missing_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx", PostgresAlterIndexActionType.RESET_STORAGE_PARAMETERS,
        )
        with pytest.raises(ValueError, match="storage_parameters"):
            expr.to_sql()

    def test_alter_statistics_missing_params_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(
            d, "idx", PostgresAlterIndexActionType.ALTER_COLUMN_STATISTICS,
        )
        with pytest.raises(ValueError, match="column_number"):
            expr.to_sql()


class TestIndexMixinDirect:
    """Test PostgresIndexMixin directly (not through PostgresDialect)."""

    class _Host:
        version = (9, 0, 0)
        name = "PostgreSQL"
        def format_identifier(self, s): return f'"{s}"'

        def version_at_least(self, floor):
            return self.version >= floor

    class _IndexMixinLow(_Host, PostgresIndexMixin):
        pass

    class _HostHigh:
        version = (15, 0, 0)
        name = "PostgreSQL"
        def format_identifier(self, s): return f'"{s}"'

        def version_at_least(self, floor):
            return self.version >= floor

    class _IndexMixinHigh(_HostHigh, PostgresIndexMixin):
        pass

    def test_supports_create_statistics_low(self):
        assert not self._IndexMixinLow().supports_create_statistics()

    def test_supports_statistics_mcv_low(self):
        assert not self._IndexMixinLow().supports_statistics_mcv()

    def test_supports_statistics_dependencies_low(self):
        assert not self._IndexMixinLow().supports_statistics_dependencies()

    def test_supports_statistics_ndistinct_low(self):
        assert not self._IndexMixinLow().supports_statistics_ndistinct()

    def test_supports_create_index(self):
        assert self._IndexMixinHigh().supports_create_index() is True

    def test_supports_drop_index(self):
        assert self._IndexMixinHigh().supports_drop_index() is True

    def test_supports_unique_index(self):
        assert self._IndexMixinHigh().supports_unique_index() is True

    def test_supports_index_if_not_exists_low(self):
        assert not self._IndexMixinLow().supports_index_if_not_exists()

    def test_supports_index_if_exists(self):
        assert self._IndexMixinHigh().supports_index_if_exists() is True

    def test_format_create_index_expression_column(self):
        from rhosocial.activerecord.backend.expression import Column, Parameter  # noqa: F401
        d = PostgresDialect((15, 0, 0))
        expr = CreateIndexStatement(d, Index(d, 'idx_e'), Table(d, 't'), [Column(d, "a")])
        sql, _ = expr.to_sql()
        assert '"a"' in sql

    def test_include_gist_low_raises(self):
        d = PostgresDialect((11, 0, 0))
        expr = CreateIndexStatement(
            d, Index(d, 'idx_g'), Table(d, 't'), ["a"], include=["b"], index_type="gist",
        )
        with pytest.raises(ValueError, match="INCLUDE for GiST"):
            expr.to_sql()

    def test_include_spgist_low_raises(self):
        d = PostgresDialect((12, 0, 0))
        expr = CreateIndexStatement(
            d, Index(d, 'idx_s'), Table(d, 't'), ["a"], include=["b"], index_type="spgist",
        )
        with pytest.raises(ValueError, match="INCLUDE for SP-GiST"):
            expr.to_sql()

    def test_unsupported_alter_index_action_raises(self):
        d = PostgresDialect()
        expr = PostgresAlterIndexStatement(d, "idx", "INVALID")
        with pytest.raises(ValueError, match="Unsupported ALTER INDEX action"):
            expr.to_sql()

    def test_reindex_expression_to_sql(self):
        d = PostgresDialect((15, 0, 0))
        expr = PostgresReindexStatement(d, "INDEX", "idx_test")
        sql, _ = expr.to_sql()
        assert "REINDEX INDEX" in sql
        assert "idx_test" in sql

