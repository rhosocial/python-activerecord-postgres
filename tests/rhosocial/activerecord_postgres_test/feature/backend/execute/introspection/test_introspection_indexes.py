# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/introspection/test_introspection_indexes.py
"""
Tests for PostgreSQL index introspection functionality.

This module tests the list_indexes and get_index_info methods for retrieving index metadata.

The parser half runs offline from synthetic catalogue rows: the statement
resolves one row per index position, so a row carries the key/include split,
the per-column ``indoption`` bits, the expression text and the validity flags
beside the column it describes. The live half builds the shapes PostgreSQL
offers -- DESC/NULLS FIRST, INCLUDE, expression, partial -- and reads them back
through the real catalogue.
"""

from types import SimpleNamespace

import pytest

from rhosocial.activerecord.backend.expression.introspection import (
    IndexInfoQueryStatement,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.introspection.introspector import (
    PostgreSQLIntrospectorMixin,
)
from rhosocial.activerecord.backend.introspection.types import (
    IndexColumnInfo,
    IndexInfo,
    IndexType,
)


class _FakeBackend:
    """The introspector's own dependency, without a connection."""

    def __init__(self, dialect, database="app"):
        self.dialect = dialect
        self._cached_version = None
        self.config = SimpleNamespace(
            database=database,
            default_schema="public",
            search_path=None,
        )

    def get_cached_server_version(self):
        return self._cached_version


class _ParsingIntrospector(PostgreSQLIntrospectorMixin):
    """An introspector with no executor: parsing never asks for one."""

    def __init__(self, backend):
        self._backend = backend


def _parser(version=(17, 0, 0)):
    return _ParsingIntrospector(_FakeBackend(PostgresDialect(version=version)))


def _index_sql(version=(17, 0, 0), schema="public", table="users"):
    return IndexInfoQueryStatement(
        PostgresDialect(version=version), table, schema=schema
    ).to_sql()


def _row(index_name, position, column_name, option=0, **overrides):
    """One catalogue row: a key column unless the caller says otherwise."""
    row = {
        "index_name": index_name,
        "column_name": column_name,
        "column_position": position,
        "is_unique": False,
        "is_primary": False,
        "index_type": "btree",
        "filter_condition": None,
        "is_valid": True,
        "is_ready": True,
        "key_column_count": 1,
        "column_count": 1,
        "indoption": option,
        "expression": None,
    }
    row.update(overrides)
    return row


class TestIndexStatementShape:
    """The statement must read what the parser keys on."""

    def test_key_and_include_counts_are_projected(self):
        sql, _ = _index_sql()
        assert 'ix.indnkeyatts AS "key_column_count"' in sql
        assert 'ix.indnatts AS "column_count"' in sql

    def test_pre_include_server_omits_the_key_count(self):
        # ``indnkeyatts`` arrived with INCLUDE in PostgreSQL 11; asking a 9/10
        # server for it fails the whole statement with ``column does not exist``.
        for version in ((9, 6, 0), (10, 0, 0)):
            sql, _ = _index_sql(version=version)
            assert "indnkeyatts" not in sql, version
            assert 'ix.indnatts AS "column_count"' in sql, version

    def test_positions_drive_the_rows_not_the_attribute_join(self):
        sql, _ = _index_sql()
        # A correlated generate_series would need LATERAL; the uncorrelated
        # range filtered by indnatts is the plain cross join that replaces it.
        assert 'GENERATE_SERIES(1, 32) AS "s"("pos")' in sql
        assert "s.pos <= ix.indnatts" in sql
        assert "ANY (ix.indkey)" not in sql

    def test_expression_text_comes_from_the_catalogue_per_column(self):
        sql, _ = _index_sql()
        assert "pg_get_indexdef" in sql.lower()
        assert "ix.indkey[s.pos - 1]" in sql
        # The projection is the expression key; a plain column reads NULL.
        assert "CASE WHEN" in sql

    def test_option_bits_and_visibility_are_projected(self):
        sql, _ = _index_sql()
        assert "ix.indoption[s.pos - 1]" in sql
        assert 'ix.indisvalid AS "is_valid"' in sql
        assert 'ix.indisready AS "is_ready"' in sql
        assert 'ix.indpred AS "filter_condition"' in sql

    def test_the_statement_still_binds_only_schema_and_table(self):
        _, params = _index_sql(schema="public", table="users")
        assert params == ("public", "users")


class TestIndexShapeParsing:
    """Each catalogue shape, parsed from the rows the statement returns."""

    def test_a_plain_btree_index_is_one_ascending_key(self):
        index = _parser().parse_indexes(
            [_row("idx_users_email", 1, "email", index_type="btree")],
            "users",
            "public",
        )[0]

        assert index.index_type == IndexType.BTREE
        assert index.filter_condition is None
        assert index.is_visible is True
        assert len(index.columns) == 1
        column = index.columns[0]
        assert isinstance(column, IndexColumnInfo)
        assert column.name == "email"
        assert column.ordinal_position == 1
        assert column.is_descending is False
        # ASC means NULLS LAST on btree; the bit is read, not defaulted.
        assert column.is_nulls_first is False
        assert column.expression is None
        assert column.is_included is False
        # PostgreSQL has no prefix indexes: the whole value is indexed.
        assert column.prefix_length is None

    def test_desc_nulls_first_is_decoded_from_indoption(self):
        index = _parser().parse_indexes(
            [
                _row("idx_users_name_age", 1, "name", option=0, key_column_count=2,
                     column_count=2),
                _row("idx_users_name_age", 2, "age", option=3, key_column_count=2,
                     column_count=2),
            ],
            "users",
            "public",
        )[0]

        assert [column.name for column in index.columns] == ["name", "age"]
        assert index.columns[0].is_descending is False
        assert index.columns[0].is_nulls_first is False
        # 3 = DESC (bit 0) | NULLS FIRST (bit 1).
        assert index.columns[1].is_descending is True
        assert index.columns[1].is_nulls_first is True

    def test_include_columns_are_leaf_copies_after_the_keys(self):
        index = _parser().parse_indexes(
            [
                _row("idx_users_email_cover", 1, "email", key_column_count=1,
                     column_count=3),
                _row("idx_users_email_cover", 2, "name", option=None,
                     key_column_count=1, column_count=3),
                _row("idx_users_email_cover", 3, "age", option=None,
                     key_column_count=1, column_count=3),
            ],
            "users",
            "public",
        )[0]

        keys = [column for column in index.columns if not column.is_included]
        included = [column for column in index.columns if column.is_included]
        assert [column.name for column in keys] == ["email"]
        assert [column.name for column in included] == ["name", "age"]
        # indoption has no element for an INCLUDE position, so there is no
        # ordering to report -- None, never a made-up False.
        for column in included:
            assert column.is_nulls_first is None
            assert column.is_descending is False

    def test_include_entries_follow_the_keys_whatever_the_row_order(self):
        index = _parser().parse_indexes(
            [
                _row("idx_cover", 3, "tag", option=None, key_column_count=1,
                     column_count=3),
                _row("idx_cover", 1, "a", key_column_count=1, column_count=3),
                _row("idx_cover", 2, "b", option=None, key_column_count=1,
                     column_count=3),
            ],
            "users",
            "public",
        )[0]

        assert [column.name for column in index.columns] == ["a", "b", "tag"]
        assert [column.is_included for column in index.columns] == [False, True, True]
        assert [column.ordinal_position for column in index.columns] == [1, 2, 3]

    def test_a_pure_expression_index_is_reported_not_dropped(self):
        index = _parser().parse_indexes(
            [
                _row("idx_users_lower_name", 1, None, expression="lower(name)",
                     key_column_count=1, column_count=1),
            ],
            "users",
            "public",
        )[0]

        assert len(index.columns) == 1
        column = index.columns[0]
        # An expression alias in name would read as a column that is not there.
        assert column.name == ""
        assert column.expression == "lower(name)"
        assert column.is_included is False
        assert column.ordinal_position == 1

    def test_a_partial_index_keeps_its_predicate(self):
        index = _parser().parse_indexes(
            [
                _row("idx_users_active", 1, "email",
                     filter_condition="(active = true)"),
            ],
            "users",
            "public",
        )[0]

        assert index.filter_condition == "(active = true)"

    def test_an_invalid_or_unready_index_is_invisible(self):
        invalid = _parser().parse_indexes(
            [_row("idx_users_email", 1, "email", is_valid=False)],
            "users",
            "public",
        )[0]
        assert invalid.is_visible is False

        unready = _parser().parse_indexes(
            [_row("idx_users_email", 1, "email", is_ready=False)],
            "users",
            "public",
        )[0]
        assert unready.is_visible is False

    def test_a_non_btree_method_reports_no_nulls_ordering(self):
        # DESC and NULLS FIRST are btree options. A GIN key has an indoption
        # element, but reading it as ordering would invent a fact.
        index = _parser().parse_indexes(
            [_row("idx_events_payload", 1, "payload", index_type="gin", option=0)],
            "events",
            "public",
        )[0]

        assert index.index_type == IndexType.GIN
        assert index.columns[0].is_nulls_first is None
        assert index.columns[0].is_descending is False


class TestListIndexes:
    """Tests for list_indexes method."""

    def test_list_indexes_returns_list(self, backend_with_tables):
        """Test that list_indexes returns a list."""
        indexes = backend_with_tables.introspector.list_indexes("users")

        assert isinstance(indexes, list)
        assert len(indexes) > 0

    def test_list_indexes_includes_expected_indexes(self, backend_with_tables):
        """Test that list_indexes includes expected indexes."""
        indexes = backend_with_tables.introspector.list_indexes("users")
        index_names = [idx.name for idx in indexes]

        # Primary key index
        assert "users_pkey" in index_names
        # Email unique index
        assert "idx_users_email" in index_names
        # Composite index
        assert "idx_users_name_age" in index_names

    def test_list_indexes_nonexistent_table(self, backend_with_tables):
        """Test list_indexes for non-existent table."""
        indexes = backend_with_tables.introspector.list_indexes("nonexistent_table")

        assert isinstance(indexes, list)
        assert len(indexes) == 0

    def test_list_indexes_caching(self, backend_with_tables):
        """Test that index list is cached."""
        indexes1 = backend_with_tables.introspector.list_indexes("users")
        indexes2 = backend_with_tables.introspector.list_indexes("users")

        # Should return the same cached list
        assert indexes1 is indexes2


class TestGetIndexInfo:
    """Tests for get_index_info method."""

    def test_get_index_info_existing(self, backend_with_tables):
        """Test get_index_info for existing index."""
        # Primary key index
        index = backend_with_tables.introspector.get_index_info("users", "users_pkey")

        assert index is not None
        assert isinstance(index, IndexInfo)
        assert index.name == "users_pkey"
        assert index.table_name == "users"

    def test_get_index_info_nonexistent(self, backend_with_tables):
        """Test get_index_info for non-existent index."""
        index = backend_with_tables.introspector.get_index_info("users", "nonexistent")

        assert index is None

    def test_get_index_info_nonexistent_table(self, backend_with_tables):
        """Test get_index_info for non-existent table."""
        index = backend_with_tables.introspector.get_index_info("nonexistent_table", "some_index")

        assert index is None


class TestGetPrimaryKey:
    """Tests for get_primary_key method."""

    def test_get_primary_key_single(self, backend_with_tables):
        """Test get_primary_key for single-column primary key."""
        pk = backend_with_tables.introspector.get_primary_key("users")

        assert pk is not None
        assert isinstance(pk, IndexInfo)
        assert pk.is_primary is True
        assert len(pk.columns) == 1
        assert pk.columns[0].name == "id"

    def test_get_primary_key_composite(self, backend_with_tables):
        """Test get_primary_key for composite primary key."""
        # Create a table with composite primary key
        backend_with_tables.execute("DROP TABLE IF EXISTS composite_pk_test CASCADE")
        backend_with_tables.execute("""
            CREATE TABLE composite_pk_test (
                id1 INTEGER NOT NULL,
                id2 INTEGER NOT NULL,
                value TEXT,
                PRIMARY KEY (id1, id2)
            )
        """)

        backend_with_tables.introspector.clear_cache()
        pk = backend_with_tables.introspector.get_primary_key("composite_pk_test")

        assert pk is not None
        assert pk.is_primary is True
        assert len(pk.columns) == 2
        column_names = [col.name for col in pk.columns]
        assert "id1" in column_names
        assert "id2" in column_names

        # Cleanup
        backend_with_tables.execute("DROP TABLE IF EXISTS composite_pk_test CASCADE")

    def test_get_primary_key_no_pk(self, backend_with_tables):
        """Test get_primary_key for table without primary key."""
        # Create a table without primary key
        backend_with_tables.execute("DROP TABLE IF EXISTS no_pk_test CASCADE")
        backend_with_tables.execute("""
            CREATE TABLE no_pk_test (
                id INTEGER,
                value TEXT
            )
        """)

        backend_with_tables.introspector.clear_cache()
        pk = backend_with_tables.introspector.get_primary_key("no_pk_test")  # noqa: F841

        # PostgreSQL always has some index; may return None or first index
        # depending on implementation
        # Cleanup
        backend_with_tables.execute("DROP TABLE IF EXISTS no_pk_test CASCADE")


class TestIndexInfoDetails:
    """Tests for index detail properties."""

    def test_index_is_unique(self, backend_with_tables):
        """Test that index uniqueness is correctly identified."""
        # Create a unique index for this test
        backend_with_tables.execute(
            "CREATE UNIQUE INDEX idx_users_email_unique ON users (email)"
        )
        backend_with_tables.introspector.clear_cache()

        indexes = backend_with_tables.introspector.list_indexes("users")
        email_unique_idx = next(
            (idx for idx in indexes if idx.name == "idx_users_email_unique"), None
        )
        assert email_unique_idx is not None
        assert email_unique_idx.is_unique is True

        # Primary key is also unique
        pk_idx = backend_with_tables.introspector.get_primary_key("users")
        assert pk_idx.is_unique is True

        # Cleanup
        backend_with_tables.execute("DROP INDEX IF EXISTS idx_users_email_unique")

    def test_index_is_non_unique(self, backend_with_tables):
        """Test that non-unique indexes are correctly identified."""
        # Create a non-unique index
        backend_with_tables.execute("CREATE INDEX idx_users_name ON users (name)")

        backend_with_tables.introspector.clear_cache()
        indexes = backend_with_tables.introspector.list_indexes("users")

        name_idx = next((idx for idx in indexes if idx.name == "idx_users_name"), None)
        assert name_idx is not None
        assert name_idx.is_unique is False

        # Cleanup
        backend_with_tables.execute("DROP INDEX IF EXISTS idx_users_name")

    def test_index_type_btree(self, backend_with_tables):
        """Test that btree index type is correctly identified."""
        indexes = backend_with_tables.introspector.list_indexes("users")

        # Most indexes should be btree
        for idx in indexes:
            if idx.index_type != IndexType.UNKNOWN:
                assert idx.index_type == IndexType.BTREE

    def test_index_columns(self, backend_with_tables):
        """Test that index columns are correctly retrieved."""
        indexes = backend_with_tables.introspector.list_indexes("users")

        # Find composite index
        name_age_idx = next(
            (idx for idx in indexes if idx.name == "idx_users_name_age"),
            None
        )
        assert name_age_idx is not None
        assert len(name_age_idx.columns) == 2
        column_names = [col.name for col in name_age_idx.columns]
        assert "name" in column_names
        assert "age" in column_names

    def test_index_column_ordinal_positions(self, backend_with_tables):
        """Test that index column ordinal positions are correct."""
        indexes = backend_with_tables.introspector.list_indexes("users")

        name_age_idx = next(
            (idx for idx in indexes if idx.name == "idx_users_name_age"),
            None
        )
        assert name_age_idx is not None

        # Check ordinal positions
        positions = [col.ordinal_position for col in name_age_idx.columns]
        assert positions[0] == 1
        assert positions[1] == 2

    def test_primary_key_detection_in_indexes(self, backend_with_tables):
        """Test that primary key is detected in indexes list."""
        indexes = backend_with_tables.introspector.list_indexes("users")

        # Primary key should be marked as primary
        pk_indexes = [idx for idx in indexes if idx.is_primary]
        assert len(pk_indexes) == 1
        assert pk_indexes[0].name == "users_pkey"


class TestSpecificIndexTypes:
    """Tests for PostgreSQL-specific index types."""

    def test_unique_index(self, backend_with_tables):
        """Test unique index detection."""
        # Primary key index is always unique
        pk_idx = backend_with_tables.introspector.get_primary_key("users")
        assert pk_idx is not None
        assert pk_idx.is_unique is True

    def test_multiple_column_index(self, backend_with_tables):
        """Test multi-column index detection."""
        indexes = backend_with_tables.introspector.list_indexes("users")

        for idx in indexes:
            if idx.name == "idx_users_name_age":
                assert len(idx.columns) == 2
                column_names = [col.name for col in idx.columns]
                assert "name" in column_names
                assert "age" in column_names


class TestAsyncIndexIntrospection:
    """Async tests for index introspection."""

    @pytest.mark.asyncio
    async def test_async_list_indexes(self, async_backend_with_tables):
        """Test async list_indexes returns index info."""
        indexes = await async_backend_with_tables.introspector.list_indexes("users")

        assert isinstance(indexes, list)
        assert len(indexes) > 0

    @pytest.mark.asyncio
    async def test_async_get_index_info(self, async_backend_with_tables):
        """Test async get_index_info for existing index."""
        index = await async_backend_with_tables.introspector.get_index_info(
            "users", "users_pkey"
        )

        assert index is not None
        assert index.name == "users_pkey"

    @pytest.mark.asyncio
    async def test_async_get_primary_key(self, async_backend_with_tables):
        """Test async get_primary_key method."""
        pk = await async_backend_with_tables.introspector.get_primary_key("users")

        assert pk is not None
        assert pk.is_primary is True
        assert len(pk.columns) == 1
        assert pk.columns[0].name == "id"

    @pytest.mark.asyncio
    async def test_async_list_indexes_caching(self, async_backend_with_tables):
        """Test that async index list is cached."""
        indexes1 = await async_backend_with_tables.introspector.list_indexes("users")
        indexes2 = await async_backend_with_tables.introspector.list_indexes("users")

        # Should return the same cached list
        assert indexes1 is indexes2


class TestIndexShapeLive:
    """The shapes the statement reports, read back from a real catalogue."""

    def test_key_include_expression_and_partial_shapes(self, backend_with_tables):
        backend = backend_with_tables
        backend.execute("DROP TABLE IF EXISTS ix_shape_probe CASCADE")
        backend.execute(
            "CREATE TABLE ix_shape_probe (id integer, a integer, b text, c integer, tag text)"
        )
        backend.execute("CREATE INDEX ix_shape_plain ON ix_shape_probe (a)")
        backend.execute(
            "CREATE INDEX ix_shape_composite ON ix_shape_probe (a, c DESC NULLS FIRST)"
        )
        backend.execute("CREATE INDEX ix_shape_expr ON ix_shape_probe (lower(b))")
        backend.execute(
            "CREATE INDEX ix_shape_partial ON ix_shape_probe (c) WHERE c > 0"
        )
        backend.introspector.clear_cache()

        try:
            indexes = {
                index.name: index
                for index in backend.introspector.list_indexes("ix_shape_probe")
            }

            plain = indexes["ix_shape_plain"]
            assert [column.name for column in plain.columns] == ["a"]
            assert plain.columns[0].is_included is False
            assert plain.is_visible is True

            composite = indexes["ix_shape_composite"]
            assert [column.name for column in composite.columns] == ["a", "c"]
            assert composite.columns[0].is_nulls_first is False
            assert composite.columns[1].is_descending is True
            assert composite.columns[1].is_nulls_first is True

            expression = indexes["ix_shape_expr"]
            assert len(expression.columns) == 1
            assert expression.columns[0].name == ""
            assert expression.columns[0].expression == "lower(b)"
            assert expression.columns[0].is_included is False

            partial = indexes["ix_shape_partial"]
            assert partial.filter_condition is not None
            assert [column.name for column in partial.columns] == ["c"]
        finally:
            backend.introspector.clear_cache()
            backend.execute("DROP TABLE IF EXISTS ix_shape_probe CASCADE")
            backend.introspector.clear_cache()

    def test_include_columns_need_postgres_11(self, backend_with_tables):
        """INCLUDE arrived with PostgreSQL 11; older servers cannot build one."""
        backend = backend_with_tables
        dialect = backend.dialect
        version = dialect.version_or_none
        if version is None or version < (11, 0, 0):
            pytest.skip("PostgreSQL 11 added INCLUDE; this server has no such index shape")
        backend.execute("DROP TABLE IF EXISTS ix_shape_include_probe CASCADE")
        backend.execute("CREATE TABLE ix_shape_include_probe (a integer, b text, tag text)")
        backend.execute(
            "CREATE INDEX ix_shape_include ON ix_shape_include_probe (a) INCLUDE (b, tag)"
        )
        backend.introspector.clear_cache()
        try:
            include = backend.introspector.list_indexes("ix_shape_include_probe")[0]
            # indnkeyatts is 1 and indnatts is 3: the two trailing names are
            # INCLUDE columns, and their positions follow the key.
            assert [column.name for column in include.columns] == ["a", "b", "tag"]
            assert [column.is_included for column in include.columns] == [
                False,
                True,
                True,
            ]
            assert [column.ordinal_position for column in include.columns] == [1, 2, 3]
            assert include.columns[1].is_nulls_first is None
        finally:
            backend.introspector.clear_cache()
            backend.execute("DROP TABLE IF EXISTS ix_shape_include_probe CASCADE")
            backend.introspector.clear_cache()