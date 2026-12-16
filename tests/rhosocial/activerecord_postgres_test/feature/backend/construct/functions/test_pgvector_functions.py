# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/functions/test_pgvector_functions.py
"""
Tests for PostgreSQL pgvector function factories.

Functions: the distance operators and their function forms, the element-wise
operators, the vector functions, the aggregates, and the typed literals for
every value family.
"""

import pytest  # noqa: F401

from rhosocial.activerecord.backend.expression import AvgFunction, Column, SumFunction
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.functions.pgvector import (
    binary_quantize,
    bit_vector_literal,
    cosine_distance,
    halfvec_literal,
    hamming_distance,
    inner_product,
    jaccard_distance,
    l1_distance,
    l2_distance,
    l2_norm,
    l2_normalize,
    sparsevec_literal,
    subvector,
    vector_add,
    vector_avg,
    vector_concat,
    vector_cosine_distance,
    vector_cosine_similarity,
    vector_dims,
    vector_distance,
    vector_hamming_distance,
    vector_inner_product,
    vector_inner_product_similarity,
    vector_jaccard_distance,
    vector_l1_distance,
    vector_l2_distance,
    vector_literal,
    vector_multiply,
    vector_norm,
    vector_subtract,
    vector_sum,
)
from rhosocial.activerecord.backend.impl.postgres.type_values.pgvector import (
    PostgresHalfvec,
    PostgresSparseVector,
    PostgresVector,
)
from rhosocial.activerecord.backend.expression.operators import (
    ArithmeticOperation,
    BinaryExpression,
)
from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression


class TestPgvectorDistanceFunctions:
    """Tests for pgvector distance operator functions."""

    def test_vector_l2_distance_strings(self, postgres_dialect: PostgresDialect):
        """Test L2 distance with string inputs."""
        result = vector_l2_distance(postgres_dialect, "embedding", "[1.0,2.0,3.0]")
        assert isinstance(result, BinaryExpression)
        sql, params = result.to_sql()
        assert "<->" in sql

    def test_vector_cosine_distance_strings(self, postgres_dialect: PostgresDialect):
        """Test cosine distance with string inputs."""
        result = vector_cosine_distance(postgres_dialect, "embedding", "[1.0,2.0,3.0]")
        assert isinstance(result, BinaryExpression)
        sql, params = result.to_sql()
        assert "<=>" in sql

    def test_vector_inner_product_strings(self, postgres_dialect: PostgresDialect):
        """Test inner product with string inputs."""
        result = vector_inner_product(postgres_dialect, "embedding", "[1.0,2.0,3.0]")
        assert isinstance(result, BinaryExpression)
        sql, params = result.to_sql()
        assert "<#>" in sql

    def test_vector_l2_distance_with_postgresvector(self, postgres_dialect: PostgresDialect):
        """Test L2 distance with PostgresVector input."""
        vec = PostgresVector([1.0, 2.0, 3.0])
        result = vector_l2_distance(postgres_dialect, "embedding", vec)
        assert isinstance(result, BinaryExpression)
        sql, params = result.to_sql()
        assert "<->" in sql
        assert "VECTOR(3)" in sql

    def test_vector_cosine_distance_with_list(self, postgres_dialect: PostgresDialect):
        """Test cosine distance with List[float] input."""
        result = vector_cosine_distance(postgres_dialect, "embedding", [1.0, 2.0, 3.0])
        assert isinstance(result, BinaryExpression)
        sql, params = result.to_sql()
        assert "<=>" in sql
        assert "VECTOR(3)" in sql

    def test_vector_inner_product_with_list(self, postgres_dialect: PostgresDialect):
        """Test inner product with List[float] input."""
        result = vector_inner_product(postgres_dialect, "embedding", [1.0, 2.0, 3.0])
        assert isinstance(result, BinaryExpression)
        sql, params = result.to_sql()
        assert "<#>" in sql
        assert "VECTOR(3)" in sql

    def test_vector_cosine_similarity(self, postgres_dialect: PostgresDialect):
        """Test cosine similarity expression (1 - cosine_distance)."""
        result = vector_cosine_similarity(postgres_dialect, "embedding", [1.0, 2.0, 3.0])
        # The similarity is arithmetic: 1 - (column <=> query), which the
        # word-form separation names ArithmeticOperation.
        assert isinstance(result, ArithmeticOperation)
        sql, params = result.to_sql()
        assert "-" in sql
        assert "<=>" in sql
        # The distance must be grouped: without the parentheses the server
        # reads ``1 - col <=> x`` as ``(1 - col) <=> x`` and refuses it.
        assert " - (" in sql
        assert "<=>" in sql


class TestPgvectorLiteralFunction:
    """Tests for vector_literal function."""

    def test_vector_literal_with_values(self, postgres_dialect: PostgresDialect):
        """Test constructing vector literal from values."""
        result = vector_literal(postgres_dialect, [1.0, 2.0, 3.0])
        assert isinstance(result, BaseExpression)
        sql, params = result.to_sql()
        assert "VECTOR(3)" in sql

    def test_vector_literal_with_dimensions(self, postgres_dialect: PostgresDialect):
        """Test constructing vector literal with explicit dimensions."""
        result = vector_literal(postgres_dialect, [1.0, 2.0, 3.0], dimensions=3)
        sql, params = result.to_sql()
        assert "VECTOR(3)" in sql

    def test_vector_literal_returns_expression(self, postgres_dialect: PostgresDialect):
        """Test that vector_literal returns a BaseExpression."""
        result = vector_literal(postgres_dialect, [1.0, 2.0])
        assert isinstance(result, BaseExpression)

    def test_all_functions_return_expression_objects(self, postgres_dialect: PostgresDialect):
        """Test that all pgvector functions return Expression objects (not strings)."""
        vec = [1.0, 2.0, 3.0]
        assert isinstance(vector_l2_distance(postgres_dialect, "col", vec), BaseExpression)
        assert isinstance(vector_cosine_distance(postgres_dialect, "col", vec), BaseExpression)
        assert isinstance(vector_inner_product(postgres_dialect, "col", vec), BaseExpression)
        assert isinstance(vector_cosine_similarity(postgres_dialect, "col", vec), BaseExpression)
        assert isinstance(vector_literal(postgres_dialect, vec), BaseExpression)


class TestPgvectorExtendedOperators:
    """Tests for the operators added with pgvector 0.7+."""

    def test_l1_distance(self, postgres_dialect):
        result = vector_l1_distance(postgres_dialect, "col", [1.0, 2.0])
        sql, params = result.to_sql()
        assert "<+>" in sql

    def test_hamming_distance(self, postgres_dialect):
        result = vector_hamming_distance(postgres_dialect, "col", "101")
        sql, params = result.to_sql()
        assert "<~>" in sql

    def test_jaccard_distance(self, postgres_dialect):
        result = vector_jaccard_distance(postgres_dialect, "col", "101")
        sql, params = result.to_sql()
        # psycopg escapes a literal percent sign for interpolation.
        assert "<%%>" in sql

    def test_inner_product_similarity_negates(self, postgres_dialect):
        result = vector_inner_product_similarity(postgres_dialect, "col", [1.0, 2.0])
        sql, params = result.to_sql()
        assert "* %s" in sql
        assert -1 in params

    def test_element_wise_operators(self, postgres_dialect):
        for factory, symbol in (
            (vector_add, "+"),
            (vector_subtract, "-"),
            (vector_multiply, "*"),
            (vector_concat, "||"),
        ):
            sql, params = factory(
                postgres_dialect, Column(postgres_dialect, "a"), [1.0, 2.0]
            ).to_sql()
            assert symbol in sql

    def test_metric_and_kind_validation(self, postgres_dialect):
        with pytest.raises(ValueError, match="Unsupported pgvector kind"):
            vector_l2_distance(postgres_dialect, "a", [1.0], kind="bad")
        # The metric is judged against the family it is requested for.
        with pytest.raises(ValueError, match="Unsupported bit metric"):
            vector_distance(postgres_dialect, "a", "101", metric="l2", kind="bit").to_sql()


class TestPgvectorFunctions:
    """Tests for the function forms of the distance family."""

    def test_distance_functions(self, postgres_dialect):
        column = Column(postgres_dialect, "embedding")
        for factory, name in (
            (l2_distance, "L2_DISTANCE"),
            (cosine_distance, "COSINE_DISTANCE"),
            (inner_product, "INNER_PRODUCT"),
            (l1_distance, "L1_DISTANCE"),
        ):
            sql, params = factory(postgres_dialect, column, [1.0, 2.0]).to_sql()
            assert name in sql

    def test_binary_distance_functions(self, postgres_dialect):
        column = Column(postgres_dialect, "embedding")
        for factory, name in (
            (hamming_distance, "HAMMING_DISTANCE"),
            (jaccard_distance, "JACCARD_DISTANCE"),
        ):
            sql, params = factory(postgres_dialect, column, "101", dimensions=3).to_sql()
            assert name in sql
            assert "BIT(3)" in sql

    def test_norm_functions(self, postgres_dialect):
        column = Column(postgres_dialect, "embedding")
        assert "VECTOR_NORM" in vector_norm(postgres_dialect, column).to_sql()[0]
        assert "L2_NORM" in l2_norm(postgres_dialect, column, kind="halfvec").to_sql()[0]
        assert "L2_NORMALIZE" in l2_normalize(postgres_dialect, column).to_sql()[0]
        assert "VECTOR_DIMS" in vector_dims(postgres_dialect, column).to_sql()[0]

    def test_subvector(self, postgres_dialect):
        column = Column(postgres_dialect, "embedding")
        sql, params = subvector(postgres_dialect, column, 1, 3).to_sql()
        assert "SUBVECTOR" in sql
        with pytest.raises(ValueError, match="one-based"):
            subvector(postgres_dialect, column, 0, 3)
        with pytest.raises(ValueError, match="count"):
            subvector(postgres_dialect, column, 1, 0)

    def test_binary_quantize_cast(self, postgres_dialect):
        column = Column(postgres_dialect, "embedding")
        sql, params = binary_quantize(postgres_dialect, column, bit_dimensions=3).to_sql()
        assert "BINARY_QUANTIZE" in sql
        assert "BIT(3)" in sql

    def test_aggregates(self, postgres_dialect):
        column = Column(postgres_dialect, "embedding")
        avg = vector_avg(postgres_dialect, column)
        total = vector_sum(postgres_dialect, column, kind="halfvec")
        assert isinstance(avg, AvgFunction)
        assert isinstance(total, SumFunction)
        assert "AVG" in avg.to_sql()[0]
        assert "SUM" in total.to_sql()[0]

    def test_vector_distance_node_defers_metric_validation(self, postgres_dialect):
        """The node carries the request; the formatter judges the metric."""
        expr = vector_distance(postgres_dialect, "embedding", [1.0], metric="l1")
        assert " <+> " in expr.to_sql()[0]
        with pytest.raises(ValueError, match="Unsupported vector metric"):
            vector_distance(postgres_dialect, "embedding", [1.0], metric="bad").to_sql()


class TestPgvectorLiterals:
    """Type construction for the dense, sparse and binary families."""

    def test_halfvec_literal(self, postgres_dialect):
        sql, params = halfvec_literal(postgres_dialect, [1.0, 2.0]).to_sql()
        assert "HALFVEC(2)" in sql

    def test_sparsevec_literal(self, postgres_dialect):
        sql, params = sparsevec_literal(postgres_dialect, {1: 1.0, 3: 2.0}, 5).to_sql()
        assert "SPARSEVEC(5)" in sql
        assert "{1:1.0,3:2.0}/5" in params

    def test_bit_literal(self, postgres_dialect):
        sql, params = bit_vector_literal(postgres_dialect, "101", 3).to_sql()
        assert "BIT(3)" in sql

    def test_halfvec_value_operand(self, postgres_dialect):
        sql, params = vector_l2_distance(
            postgres_dialect,
            Column(postgres_dialect, "col"),
            PostgresHalfvec([1.0, 2.0]),
            kind="halfvec",
        ).to_sql()
        assert "HALFVEC(2)" in sql

    def test_sparsevec_value_operand(self, postgres_dialect):
        sql, params = vector_l2_distance(
            postgres_dialect,
            Column(postgres_dialect, "col"),
            PostgresSparseVector({1: 1.0, 3: 2.0}, 5),
            kind="sparsevec",
        ).to_sql()
        assert "SPARSEVEC(5)" in sql
