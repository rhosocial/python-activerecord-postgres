# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/postgres/extension/ltree/test_ltree_integration.py

"""Integration tests for PostgreSQL ltree extension with real database.

These tests require a live PostgreSQL connection with ltree extension installed
and test:
- ltree path operations (@>, <@, ~)
- Ancestor/descendant queries
- nlevel and subpath functions
- GiST index on ltree columns
- ltxtquery search (@ operator)
"""

import pytest
import pytest_asyncio

from rhosocial.activerecord_postgres_test.feature.backend.utils import (
    ensure_extension_installed,
    async_ensure_extension_installed,
)
from rhosocial.activerecord.backend.expression import (
    CreateTableStatement,
    ColumnDefinition,
    ColumnConstraint,
    DropTableStatement,
    InsertStatement,
    QueryStatement,
    Column,
    CreateIndexStatement,
    OrderByClause,
    BinaryExpression,
    ColumnPrimaryKeyConstraint,
)
from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.expression.statements import ValuesSource
from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.functions.function_call import FunctionCall
from rhosocial.activerecord.backend.expression.functions import count
from rhosocial.activerecord.backend.expression import cast
from rhosocial.activerecord.backend.expression.sources import Subquery
from rhosocial.activerecord.backend.impl.postgres.functions.ltree import ltree_literal
from rhosocial.activerecord.backend.expression.predicates import (
    ComparisonPredicate,
    LogicalPredicate,
)
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.backend.expression.types import (
    TextType,
)
from rhosocial.activerecord.backend.impl.postgres.expression.types import (
    PostgresSerialType,
    PostgresLtreeType,
    PostgresLqueryType,
    PostgresLtxtqueryType,
)


def _typed_ltree_value(dialect, value, target_type=PostgresLtreeType):
    return cast(dialect, ltree_literal(dialect, value), target_type(dialect))


# --- Sync fixture and tests ---


@pytest.fixture
def ltree_env(postgres_backend_single):
    """Independent test environment for ltree extension."""
    backend = postgres_backend_single
    ensure_extension_installed(backend, "ltree")
    dialect = backend.dialect

    # Clean up residual tables from previous runs
    for table in ["test_ltree", "test_ltree_tree", "test_ltree_func",
                       "test_ltree_idx", "test_ltree_txtq"]:
        drop_expr = DropTableStatement(dialect=dialect, table=Table(dialect, table), if_exists=True)
        sql, params = drop_expr.to_sql()
        backend.execute(sql, params)

    # Setup: create test_ltree table
    create_ltree = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_ltree.to_sql()
    backend.execute(sql, params)

    # Insert data into test_ltree
    insert_ltree = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "Top"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science.Physics"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.History"), PostgresLtreeType(dialect))],
            ],
        ),
    )
    sql, params = insert_ltree.to_sql()
    backend.execute(sql, params)

    # Setup: create test_ltree_tree table
    create_tree = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_tree'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
            ColumnDefinition(dialect, name="label", data_type=TextType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_tree.to_sql()
    backend.execute(sql, params)

    # Insert data into test_ltree_tree
    insert_tree = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_tree'),
        columns=["path", "label"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "root"), PostgresLtreeType(dialect)), Parameter(dialect, "Root")],
                [
                    cast(dialect, Parameter(dialect, "root.level1"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Level 1")
                ],
                [
                    cast(dialect, Parameter(dialect, "root.level1.level2a"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Level 2a")
                ],
                [
                    cast(dialect, Parameter(dialect, "root.level1.level2b"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Level 2b")
                ],
                [
                    cast(dialect, Parameter(dialect, "root.other"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Other branch")
                ],
            ],
        ),
    )
    sql, params = insert_tree.to_sql()
    backend.execute(sql, params)

    # Setup: create test_ltree_func table
    create_func = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_func'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_func.to_sql()
    backend.execute(sql, params)

    # Insert data into test_ltree_func
    insert_func = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_func'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [[cast(dialect, Parameter(dialect, "A.B.C.D"), PostgresLtreeType(dialect))]],
        ),
    )
    sql, params = insert_func.to_sql()
    backend.execute(sql, params)

    # Setup: create test_ltree_idx table
    create_idx_table = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_idx'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_idx_table.to_sql()
    backend.execute(sql, params)

    # Insert data into test_ltree_idx
    insert_idx = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_idx'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "a.b.c"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "a.b.d"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "x.y.z"), PostgresLtreeType(dialect))],
            ],
        ),
    )
    sql, params = insert_idx.to_sql()
    backend.execute(sql, params)

    # Create GiST index on test_ltree_idx
    create_index = CreateIndexStatement(
        dialect=dialect,
        index=Index(dialect, 'idx_ltree_path'),
        table=Table(dialect, 'test_ltree_idx'),
        columns=["path"],
        index_type="GIST",
        if_not_exists=True,
    )
    sql, params = create_index.to_sql()
    backend.execute(sql, params)

    # Setup: create test_ltree_txtq table
    create_txtq = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_txtq'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_txtq.to_sql()
    backend.execute(sql, params)

    # Insert data into test_ltree_txtq
    insert_txtq = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_txtq'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science.Physics"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.History"), PostgresLtreeType(dialect))],
            ],
        ),
    )
    sql, params = insert_txtq.to_sql()
    backend.execute(sql, params)

    yield backend, dialect

    # Teardown: drop tables
    for table in [
        "test_ltree",
        "test_ltree_tree",
        "test_ltree_func",
        "test_ltree_idx",
        "test_ltree_txtq",
    ]:
        drop_expr = DropTableStatement(
            dialect=dialect,
            table=Table(dialect, table),
            if_exists=True,
        )
        sql, params = drop_expr.to_sql()
        backend.execute(sql, params)


class TestLtreeIntegration:
    """Integration tests for ltree extension."""

    def test_ltree_path_operations(self, ltree_env):
        """Test ltree path operators @>, <@, ~ with table data."""
        backend, dialect = ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Test @> (ancestor) operator: does 'Top.Science' contain 'Top.Science.Astronomy'?
        ancestor_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@>",
                _typed_ltree_value(dialect, "Top.Science"),
                Column(dialect, "path"),
            ),
        ).as_("is_ancestor")
        query = QueryStatement(
            dialect=dialect,
            select=[ancestor_expr, Column(dialect, "path")],
            from_=Table(dialect, "test_ltree"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "path"),
                cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect)),
            ),
        )
        sql, params = query.to_sql()
        result = backend.execute(sql, params, options=opts)
        assert result.data is not None
        assert result.data[0]['is_ancestor'] is True

        # 'Top.History' does not contain 'Top.Science.Astronomy'
        not_ancestor_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@>",
                _typed_ltree_value(dialect, "Top.History"),
                Column(dialect, "path"),
            ),
        ).as_("is_ancestor")
        query2 = QueryStatement(
            dialect=dialect,
            select=[not_ancestor_expr, Column(dialect, "path")],
            from_=Table(dialect, "test_ltree"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "path"),
                cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect)),
            ),
        )
        sql2, params2 = query2.to_sql()
        result2 = backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        assert result2.data[0]['is_ancestor'] is False

        # Test <@ (descendant) operator
        descendant_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "<@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "Top.Science"),
            ),
        ).as_("is_descendant")
        query3 = QueryStatement(
            dialect=dialect,
            select=[descendant_expr, Column(dialect, "path")],
            from_=Table(dialect, "test_ltree"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "path"),
                cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect)),
            ),
        )
        sql3, params3 = query3.to_sql()
        result3 = backend.execute(sql3, params3, options=opts)
        assert result3.data is not None
        assert result3.data[0]['is_descendant'] is True

        # Test ~ (lquery match) operator: find paths matching pattern
        # Use Parameter in SELECT to compute the match, then filter in Python
        match_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "~",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "Top.Science.*", PostgresLqueryType),
            ),
        ).as_("matches")
        query4 = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), match_expr],
            from_=Table(dialect, "test_ltree"),
            order_by=OrderByClause(dialect, [Column(dialect, "path")]),
        )
        sql4, params4 = query4.to_sql()
        result4 = backend.execute(sql4, params4, options=opts)
        assert result4.data is not None
        matched = [r for r in result4.data if r['matches'] is True]
        paths = [r['path'] for r in matched]
        assert len(matched) >= 2
        assert 'Top.Science' in paths
        assert 'Top.Science.Astronomy' in paths

    def test_ltree_ancestor_descendant(self, ltree_env):
        """Test finding all ancestors and descendants of a path."""
        backend, dialect = ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Find all ancestors of 'root.level1.level2a'
        # Use @> operator via Parameter in SELECT, then filter in Python
        ancestor_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@>",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "root.level1.level2a"),
            ),
        ).as_("is_ancestor")
        query = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), Column(dialect, "label"), ancestor_expr],
            from_=Table(dialect, "test_ltree_tree"),
        )
        sql, params = query.to_sql()
        result = backend.execute(sql, params, options=opts)
        assert result.data is not None
        ancestors = [r for r in result.data if r['is_ancestor'] is True]
        assert len(ancestors) == 3  # root, root.level1, root.level1.level2a
        labels = [r['label'] for r in ancestors]
        assert 'Root' in labels
        assert 'Level 1' in labels
        assert 'Level 2a' in labels

        # Find all descendants of 'root.level1'
        descendant_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "<@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "root.level1"),
            ),
        ).as_("is_descendant")
        query2 = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), Column(dialect, "label"), descendant_expr],
            from_=Table(dialect, "test_ltree_tree"),
            order_by=OrderByClause(dialect, [Column(dialect, "path")]),
        )
        sql2, params2 = query2.to_sql()
        result2 = backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        descendants = [r for r in result2.data if r['is_descendant'] is True]
        assert len(descendants) == 3  # root.level1, root.level1.level2a, root.level1.level2b
        labels2 = [r['label'] for r in descendants]
        assert 'Level 1' in labels2
        assert 'Level 2a' in labels2
        assert 'Level 2b' in labels2

    def test_ltree_nlevel_subpath(self, ltree_env):
        """Test nlevel and subpath functions."""
        backend, dialect = ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Test nlevel: count number of labels
        nlevel_func = FunctionCall(
            dialect, "nlevel", Column(dialect, "path")
        ).as_("depth")
        query = QueryStatement(
            dialect=dialect,
            select=[nlevel_func],
            from_=Table(dialect, "test_ltree_func"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "id"),
                Parameter(dialect, 1),
            ),
        )
        sql, params = query.to_sql()
        result = backend.execute(sql, params, options=opts)
        assert result.data is not None
        assert result.data[0]['depth'] == 4

        # Test subpath: get first 2 levels
        subpath_func = FunctionCall(
            dialect, "subpath",
            Column(dialect, "path"),
            Parameter(dialect, 0),
            Parameter(dialect, 2),
        ).as_("sub")
        query2 = QueryStatement(
            dialect=dialect,
            select=[subpath_func],
            from_=Table(dialect, "test_ltree_func"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "id"),
                Parameter(dialect, 1),
            ),
        )
        sql2, params2 = query2.to_sql()
        result2 = backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        assert result2.data[0]['sub'] is not None
        assert 'A.B' in str(result2.data[0]['sub'])

        # Test subpath: get remaining from offset 2
        subpath_func2 = FunctionCall(
            dialect, "subpath",
            Column(dialect, "path"),
            Parameter(dialect, 2),
        ).as_("sub")
        query3 = QueryStatement(
            dialect=dialect,
            select=[subpath_func2],
            from_=Table(dialect, "test_ltree_func"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "id"),
                Parameter(dialect, 1),
            ),
        )
        sql3, params3 = query3.to_sql()
        result3 = backend.execute(sql3, params3, options=opts)
        assert result3.data is not None
        assert result3.data[0]['sub'] is not None
        assert 'C.D' in str(result3.data[0]['sub'])

    def test_ltree_gist_index(self, ltree_env):
        """Test creating GiST index on ltree column."""
        backend, dialect = ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Verify index exists
        query = QueryStatement(
            dialect=dialect,
            select=[count(dialect, "*", alias="cnt")],
            from_=Table(dialect, "pg_indexes"),
            where=LogicalPredicate(
            dialect, "AND",
                ComparisonPredicate(
                    dialect, "=",
                    Column(dialect, "tablename"),
                    Parameter(dialect, "test_ltree_idx"),
                ),
                ComparisonPredicate(
                    dialect, "=",
                    Column(dialect, "indexname"),
                    Parameter(dialect, "idx_ltree_path"),
                ),
            ),
        )
        sql, params = query.to_sql()
        result = backend.execute(sql, params, options=opts)
        assert result.data is not None
        assert result.data[0]['cnt'] >= 1

        # Insert data and query using index - use Parameter for <@ operator in SELECT
        descendant_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "<@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "a.b"),
            ),
        ).as_("is_descendant")
        query2 = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), descendant_expr],
            from_=Table(dialect, "test_ltree_idx"),
            order_by=OrderByClause(dialect, [Column(dialect, "path")]),
        )
        sql2, params2 = query2.to_sql()
        result2 = backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        matched = [r for r in result2.data if r['is_descendant'] is True]
        assert len(matched) >= 2

    def test_ltree_ltxtquery_search(self, ltree_env):
        """Test ltxtquery for full-text-like search on ltree paths."""
        backend, dialect = ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # @ operator with ltxtquery: paths matching 'Science & Astronomy'
        match_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "Science & Astronomy", PostgresLtxtqueryType),
            ),
        ).as_("matches")
        query = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), match_expr],
            from_=Table(dialect, "test_ltree_txtq"),
        )
        sql, params = query.to_sql()
        result = backend.execute(sql, params, options=opts)
        assert result.data is not None
        matched = [r for r in result.data if r['matches'] is True]
        assert len(matched) >= 1
        paths = [r['path'] for r in matched]
        assert 'Top.Science.Astronomy' in paths


# --- Async fixture and tests ---


@pytest_asyncio.fixture
async def async_ltree_env(async_postgres_backend_single):
    """Independent async test environment for ltree extension."""
    backend = async_postgres_backend_single
    await async_ensure_extension_installed(backend, "ltree")
    dialect = backend.dialect

    # Clean up residual tables from previous runs
    for table in ["test_ltree_async", "test_ltree_tree_async",
                       "test_ltree_func_async", "test_ltree_idx_async",
                       "test_ltree_txtq_async"]:
        drop_expr = DropTableStatement(dialect=dialect, table=Table(dialect, table), if_exists=True)
        sql, params = drop_expr.to_sql()
        await backend.execute(sql, params)

    # Setup: create test_ltree_async table
    create_ltree = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_async'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_ltree.to_sql()
    await backend.execute(sql, params)

    # Insert data into test_ltree_async
    insert_ltree = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_async'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "Top"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science.Physics"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.History"), PostgresLtreeType(dialect))],
            ],
        ),
    )
    sql, params = insert_ltree.to_sql()
    await backend.execute(sql, params)

    # Setup: create test_ltree_tree_async table
    create_tree = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_tree_async'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
            ColumnDefinition(dialect, name="label", data_type=TextType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_tree.to_sql()
    await backend.execute(sql, params)

    # Insert data into test_ltree_tree_async
    insert_tree = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_tree_async'),
        columns=["path", "label"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "root"), PostgresLtreeType(dialect)), Parameter(dialect, "Root")],
                [
                    cast(dialect, Parameter(dialect, "root.level1"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Level 1")
                ],
                [
                    cast(dialect, Parameter(dialect, "root.level1.level2a"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Level 2a")
                ],
                [
                    cast(dialect, Parameter(dialect, "root.level1.level2b"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Level 2b")
                ],
                [
                    cast(dialect, Parameter(dialect, "root.other"), PostgresLtreeType(dialect)),
                    Parameter(dialect, "Other branch")
                ],
            ],
        ),
    )
    sql, params = insert_tree.to_sql()
    await backend.execute(sql, params)

    # Setup: create test_ltree_func_async table
    create_func = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_func_async'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_func.to_sql()
    await backend.execute(sql, params)

    # Insert data into test_ltree_func_async
    insert_func = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_func_async'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [[cast(dialect, Parameter(dialect, "A.B.C.D"), PostgresLtreeType(dialect))]],
        ),
    )
    sql, params = insert_func.to_sql()
    await backend.execute(sql, params)

    # Setup: create test_ltree_idx_async table
    create_idx_table = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_idx_async'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_idx_table.to_sql()
    await backend.execute(sql, params)

    # Insert data into test_ltree_idx_async
    insert_idx = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_idx_async'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "a.b.c"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "a.b.d"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "x.y.z"), PostgresLtreeType(dialect))],
            ],
        ),
    )
    sql, params = insert_idx.to_sql()
    await backend.execute(sql, params)

    # Create GiST index on test_ltree_idx_async
    create_index = CreateIndexStatement(
        dialect=dialect,
        index=Index(dialect, 'idx_ltree_path_async'),
        table=Table(dialect, 'test_ltree_idx_async'),
        columns=["path"],
        index_type="GIST",
        if_not_exists=True,
    )
    sql, params = create_index.to_sql()
    await backend.execute(sql, params)

    # Setup: create test_ltree_txtq_async table
    create_txtq = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'test_ltree_txtq_async'),
        columns=[
            ColumnDefinition(
                dialect, name="id",
                data_type=PostgresSerialType(dialect=dialect),
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ],
            ),
            ColumnDefinition(dialect, name="path", data_type=PostgresLtreeType(dialect=dialect)),
        ],
        if_not_exists=True,
    )
    sql, params = create_txtq.to_sql()
    await backend.execute(sql, params)

    # Insert data into test_ltree_txtq_async
    insert_txtq = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'test_ltree_txtq_async'),
        columns=["path"],
        source=ValuesSource(
            dialect,
            [
                [cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.Science.Physics"), PostgresLtreeType(dialect))],
                [cast(dialect, Parameter(dialect, "Top.History"), PostgresLtreeType(dialect))],
            ],
        ),
    )
    sql, params = insert_txtq.to_sql()
    await backend.execute(sql, params)

    yield backend, dialect

    # Teardown: drop tables
    for table in [
        "test_ltree_async",
        "test_ltree_tree_async",
        "test_ltree_func_async",
        "test_ltree_idx_async",
        "test_ltree_txtq_async",
    ]:
        drop_expr = DropTableStatement(
            dialect=dialect,
            table=Table(dialect, table),
            if_exists=True,
        )
        sql, params = drop_expr.to_sql()
        await backend.execute(sql, params)


class TestAsyncLtreeIntegration:
    """Async integration tests for ltree extension."""

    @pytest.mark.asyncio
    async def test_async_ltree_path_operations(self, async_ltree_env):
        """Test ltree path operators @>, <@, ~ with table data."""
        backend, dialect = async_ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Test @> (ancestor) operator: does 'Top.Science' contain 'Top.Science.Astronomy'?
        ancestor_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@>",
                _typed_ltree_value(dialect, "Top.Science"),
                Column(dialect, "path"),
            ),
        ).as_("is_ancestor")
        query = QueryStatement(
            dialect=dialect,
            select=[ancestor_expr, Column(dialect, "path")],
            from_=Table(dialect, "test_ltree_async"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "path"),
                cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect)),
            ),
        )
        sql, params = query.to_sql()
        result = await backend.execute(sql, params, options=opts)
        assert result.data is not None
        assert result.data[0]['is_ancestor'] is True

        # 'Top.History' does not contain 'Top.Science.Astronomy'
        not_ancestor_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@>",
                _typed_ltree_value(dialect, "Top.History"),
                Column(dialect, "path"),
            ),
        ).as_("is_ancestor")
        query2 = QueryStatement(
            dialect=dialect,
            select=[not_ancestor_expr, Column(dialect, "path")],
            from_=Table(dialect, "test_ltree_async"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "path"),
                cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect)),
            ),
        )
        sql2, params2 = query2.to_sql()
        result2 = await backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        assert result2.data[0]['is_ancestor'] is False

        # Test <@ (descendant) operator
        descendant_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "<@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "Top.Science"),
            ),
        ).as_("is_descendant")
        query3 = QueryStatement(
            dialect=dialect,
            select=[descendant_expr, Column(dialect, "path")],
            from_=Table(dialect, "test_ltree_async"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "path"),
                cast(dialect, Parameter(dialect, "Top.Science.Astronomy"), PostgresLtreeType(dialect)),
            ),
        )
        sql3, params3 = query3.to_sql()
        result3 = await backend.execute(sql3, params3, options=opts)
        assert result3.data is not None
        assert result3.data[0]['is_descendant'] is True

        # Test ~ (lquery match) operator: find paths matching pattern
        match_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "~",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "Top.Science.*", PostgresLqueryType),
            ),
        ).as_("matches")
        query4 = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), match_expr],
            from_=Table(dialect, "test_ltree_async"),
            order_by=OrderByClause(dialect, [Column(dialect, "path")]),
        )
        sql4, params4 = query4.to_sql()
        result4 = await backend.execute(sql4, params4, options=opts)
        assert result4.data is not None
        matched = [r for r in result4.data if r['matches'] is True]
        paths = [r['path'] for r in matched]
        assert len(matched) >= 2
        assert 'Top.Science' in paths
        assert 'Top.Science.Astronomy' in paths

    @pytest.mark.asyncio
    async def test_async_ltree_ancestor_descendant(self, async_ltree_env):
        """Test finding all ancestors and descendants of a path."""
        backend, dialect = async_ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Find all ancestors of 'root.level1.level2a'
        ancestor_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@>",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "root.level1.level2a"),
            ),
        ).as_("is_ancestor")
        query = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), Column(dialect, "label"), ancestor_expr],
            from_=Table(dialect, "test_ltree_tree_async"),
        )
        sql, params = query.to_sql()
        result = await backend.execute(sql, params, options=opts)
        assert result.data is not None
        ancestors = [r for r in result.data if r['is_ancestor'] is True]
        assert len(ancestors) == 3  # root, root.level1, root.level1.level2a
        labels = [r['label'] for r in ancestors]
        assert 'Root' in labels
        assert 'Level 1' in labels
        assert 'Level 2a' in labels

        # Find all descendants of 'root.level1'
        descendant_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "<@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "root.level1"),
            ),
        ).as_("is_descendant")
        query2 = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), Column(dialect, "label"), descendant_expr],
            from_=Table(dialect, "test_ltree_tree_async"),
            order_by=OrderByClause(dialect, [Column(dialect, "path")]),
        )
        sql2, params2 = query2.to_sql()
        result2 = await backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        descendants = [r for r in result2.data if r['is_descendant'] is True]
        assert len(descendants) == 3  # root.level1, root.level1.level2a, root.level1.level2b
        labels2 = [r['label'] for r in descendants]
        assert 'Level 1' in labels2
        assert 'Level 2a' in labels2
        assert 'Level 2b' in labels2

    @pytest.mark.asyncio
    async def test_async_ltree_nlevel_subpath(self, async_ltree_env):
        """Test nlevel and subpath functions."""
        backend, dialect = async_ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Test nlevel: count number of labels
        nlevel_func = FunctionCall(
            dialect, "nlevel", Column(dialect, "path")
        ).as_("depth")
        query = QueryStatement(
            dialect=dialect,
            select=[nlevel_func],
            from_=Table(dialect, "test_ltree_func_async"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "id"),
                Parameter(dialect, 1),
            ),
        )
        sql, params = query.to_sql()
        result = await backend.execute(sql, params, options=opts)
        assert result.data is not None
        assert result.data[0]['depth'] == 4

        # Test subpath: get first 2 levels
        subpath_func = FunctionCall(
            dialect, "subpath",
            Column(dialect, "path"),
            Parameter(dialect, 0),
            Parameter(dialect, 2),
        ).as_("sub")
        query2 = QueryStatement(
            dialect=dialect,
            select=[subpath_func],
            from_=Table(dialect, "test_ltree_func_async"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "id"),
                Parameter(dialect, 1),
            ),
        )
        sql2, params2 = query2.to_sql()
        result2 = await backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        assert result2.data[0]['sub'] is not None
        assert 'A.B' in str(result2.data[0]['sub'])

        # Test subpath: get remaining from offset 2
        subpath_func2 = FunctionCall(
            dialect, "subpath",
            Column(dialect, "path"),
            Parameter(dialect, 2),
        ).as_("sub")
        query3 = QueryStatement(
            dialect=dialect,
            select=[subpath_func2],
            from_=Table(dialect, "test_ltree_func_async"),
            where=ComparisonPredicate(
                dialect, "=",
                Column(dialect, "id"),
                Parameter(dialect, 1),
            ),
        )
        sql3, params3 = query3.to_sql()
        result3 = await backend.execute(sql3, params3, options=opts)
        assert result3.data is not None
        assert result3.data[0]['sub'] is not None
        assert 'C.D' in str(result3.data[0]['sub'])

    @pytest.mark.asyncio
    async def test_async_ltree_gist_index(self, async_ltree_env):
        """Test creating GiST index on ltree column."""
        backend, dialect = async_ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # Verify index exists
        query = QueryStatement(
            dialect=dialect,
            select=[count(dialect, "*", alias="cnt")],
            from_=Table(dialect, "pg_indexes"),
            where=LogicalPredicate(
            dialect, "AND",
                ComparisonPredicate(
                    dialect, "=",
                    Column(dialect, "tablename"),
                    Parameter(dialect, "test_ltree_idx_async"),
                ),
                ComparisonPredicate(
                    dialect, "=",
                    Column(dialect, "indexname"),
                    Parameter(dialect, "idx_ltree_path_async"),
                ),
            ),
        )
        sql, params = query.to_sql()
        result = await backend.execute(sql, params, options=opts)
        assert result.data is not None
        assert result.data[0]['cnt'] >= 1

        # Insert data and query using index - use Parameter for <@ operator in SELECT
        descendant_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "<@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "a.b"),
            ),
        ).as_("is_descendant")
        query2 = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), descendant_expr],
            from_=Table(dialect, "test_ltree_idx_async"),
            order_by=OrderByClause(dialect, [Column(dialect, "path")]),
        )
        sql2, params2 = query2.to_sql()
        result2 = await backend.execute(sql2, params2, options=opts)
        assert result2.data is not None
        matched = [r for r in result2.data if r['is_descendant'] is True]
        assert len(matched) >= 2

    @pytest.mark.asyncio
    async def test_async_ltree_ltxtquery_search(self, async_ltree_env):
        """Test ltxtquery for full-text-like search on ltree paths."""
        backend, dialect = async_ltree_env
        opts = ExecutionOptions(stmt_type=StatementType.DQL)

        # @ operator with ltxtquery: paths matching 'Science & Astronomy'
        match_expr = Subquery(
            dialect,
            BinaryExpression(
                dialect, "@",
                Column(dialect, "path"),
                _typed_ltree_value(dialect, "Science & Astronomy", PostgresLtxtqueryType),
            ),
        ).as_("matches")
        query = QueryStatement(
            dialect=dialect,
            select=[Column(dialect, "path"), match_expr],
            from_=Table(dialect, "test_ltree_txtq_async"),
        )
        sql, params = query.to_sql()
        result = await backend.execute(sql, params, options=opts)
        assert result.data is not None
        matched = [r for r in result.data if r['matches'] is True]
        assert len(matched) >= 1
        paths = [r['path'] for r in matched]
        assert 'Top.Science.Astronomy' in paths
