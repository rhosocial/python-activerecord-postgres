# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/expression/vector_search_test.py
"""SQL-snapshot tests for the pgvector similarity-search helpers.

These tests build expressions with a bare ``PostgresDialect`` (no DB
connection) and assert on the generated SQL, so they run without a server.
"""
import pytest

from rhosocial.activerecord.backend.expression import Column, Parameter, predicates
from rhosocial.activerecord.backend.impl.postgres.functions import (
    create_vector_index,
    vector_distance,
    vector_search,
)


class TestVectorSearch:
    """Tests for the vector_search helper."""

    def test_default_select_star(self, postgres_dialect):
        expr = vector_search(postgres_dialect, "documents", [1.0, 0.5, 0.2])
        sql, params = expr.to_sql()
        assert "SELECT *" in sql
        assert 'AS "cosine_distance"' in sql
        assert "ORDER BY" in sql and "<=>" in sql
        assert "LIMIT %s" in sql
        assert params[-1] == 10

    def test_columns_and_similarity(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect,
            "documents",
            [1.0, 0.55, 0.18],
            columns=["content", "tenant"],
            include_similarity=True,
            top_k=3,
        )
        sql, params = expr.to_sql()
        assert "SELECT \"content\", \"tenant\"" in sql
        assert 'AS "cosine_distance"' in sql
        assert 'AS "cosine_similarity"' in sql
        # 1 - distance must parenthesize the distance operator.
        assert '- ("embedding" <=>' in sql
        assert "LIMIT %s" in sql and params[-1] == 3

    def test_where_filter(self, postgres_dialect):
        tenant_pred = predicates.ComparisonPredicate(
            postgres_dialect, "=", Column(postgres_dialect, "tenant"),
            Parameter(postgres_dialect, "acme"),
        )
        expr = vector_search(
            postgres_dialect, "documents", [1.0, 0.5, 0.2],
            where=tenant_pred,
        )
        sql, params = expr.to_sql()
        assert 'WHERE "tenant" = %s' in sql
        assert "acme" in params

    def test_l2_metric(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect, "documents", [0.1, 0.2, 0.9],
            metric="l2", columns=["content"],
        )
        sql, params = expr.to_sql()
        assert 'AS "l2_distance"' in sql
        assert "<->" in sql

    def test_ip_metric(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect, "documents", [0.1, 0.2, 0.9],
            metric="ip", columns=["content"],
        )
        sql, params = expr.to_sql()
        assert 'AS "inner_product"' in sql
        assert "<#>" in sql

    def test_ip_metric_with_similarity_requested(self, postgres_dialect):
        """ip now renders the positive inner product instead of silently skipping."""
        expr = vector_search(
            postgres_dialect, "documents", [0.1, 0.2, 0.9],
            metric="ip", columns=["content"], include_similarity=True,
        )
        sql, params = expr.to_sql()
        assert 'AS "inner_product"' in sql
        assert 'AS "inner_product_similarity"' in sql
        assert ") * %s AS" in sql and -1 in params

    def test_include_distance_false(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect, "documents", [0.1, 0.2, 0.9],
            columns=["content"], include_distance=False,
        )
        sql, params = expr.to_sql()
        assert "cosine_distance" not in sql

    def test_l2_similarity_alias(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect, "documents", [0.1, 0.2, 0.9],
            metric="l2", include_similarity=True,
        )
        sql, params = expr.to_sql()
        assert 'AS "l2_similarity"' in sql

    def test_invalid_metric(self, postgres_dialect):
        with pytest.raises(ValueError, match="Unsupported vector metric"):
            vector_search(postgres_dialect, "documents", [1.0], metric="bad").to_sql()

    def test_bit_hamming_metric(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect, "documents", "101", metric="hamming",
            kind="bit", dimensions=3, columns=["content"],
        )
        sql, params = expr.to_sql()
        assert "<~>" in sql
        assert 'AS "hamming_distance"' in sql
        assert "%s::BIT(3)" in sql

    def test_similarity_without_form_raises(self, postgres_dialect):
        with pytest.raises(ValueError, match="has no similarity form"):
            vector_search(
                postgres_dialect, "documents", [1.0], metric="l1",
                include_similarity=True,
            ).to_sql()

    def test_halfvec_kind(self, postgres_dialect):
        expr = vector_search(
            postgres_dialect, "documents", [0.1, 0.2], kind="halfvec",
        )
        sql, params = expr.to_sql()
        assert "%s::HALFVEC(2)" in sql

    def test_invalid_kind(self, postgres_dialect):
        with pytest.raises(ValueError, match="Unsupported pgvector kind"):
            vector_search(
                postgres_dialect, "documents", [1.0], kind="bad",
            ).to_sql()

    def test_non_positive_top_k(self, postgres_dialect):
        with pytest.raises(ValueError, match="top_k must be positive"):
            vector_search(postgres_dialect, "documents", [1.0], top_k=0).to_sql()


class TestVectorDistance:
    """Tests for the vector_distance column-name convenience."""

    def test_column_name_wrapped_as_column(self, postgres_dialect):
        expr = vector_distance(postgres_dialect, "embedding", [1.0, 0.5, 0.2])
        sql, params = expr.to_sql()
        # Column name must render as identifier, not a string literal parameter.
        assert 'AS' not in sql
        assert '"embedding" <=> %s::VECTOR(3)' in sql
        assert "embedding" not in params

    def test_l2_column(self, postgres_dialect):
        expr = vector_distance(postgres_dialect, "embedding", [1.0], metric="l2")
        sql, params = expr.to_sql()
        assert '"embedding" <-> %s::VECTOR(1)' in sql

    def test_invalid_metric(self, postgres_dialect):
        with pytest.raises(ValueError, match="Unsupported vector metric"):
            vector_distance(postgres_dialect, "embedding", [1.0], metric="bad").to_sql()


class TestCreateVectorIndex:
    """Tests for the create_vector_index helper."""

    def test_hnsw_default_cosine(self, postgres_dialect):
        expr = create_vector_index(postgres_dialect, "documents", "embedding")
        sql, params = expr.to_sql()
        assert "CREATE INDEX IF NOT EXISTS" in sql
        assert 'USING HNSW ("embedding" vector_cosine_ops)' in sql

    def test_hnsw_with_options(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            index_type="hnsw", m=16, ef_construction=64,
        )
        sql, params = expr.to_sql()
        assert "WITH (m = 16, ef_construction = 64)" in sql

    def test_ivfflat_l2(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            metric="l2", index_type="ivfflat", lists=4,
        )
        sql, params = expr.to_sql()
        assert 'USING IVFFLAT ("embedding" vector_l2_ops)' in sql
        assert "WITH (lists = 4)" in sql

    def test_ivfflat_without_lists(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            metric="l2", index_type="ivfflat",
        )
        sql, params = expr.to_sql()
        assert 'USING IVFFLAT ("embedding" vector_l2_ops)' in sql
        assert "WITH" not in sql

    def test_custom_index_name(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            index_name="doc_emb_hnsw",
        )
        sql, params = expr.to_sql()
        assert "doc_emb_hnsw" in sql

    def test_auto_index_name(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            index_type="hnsw",
        )
        sql, params = expr.to_sql()
        assert "idx_documents_embedding_hnsw" in sql

    def test_ip_opclass(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            metric="ip", index_type="hnsw",
        )
        sql, params = expr.to_sql()
        assert 'vector_ip_ops' in sql

    def test_invalid_metric(self, postgres_dialect):
        with pytest.raises(ValueError, match="Unsupported vector metric"):
            create_vector_index(postgres_dialect, "documents", "embedding",
                                metric="hamming").to_sql()

    def test_invalid_index_type(self, postgres_dialect):
        with pytest.raises(ValueError, match="Unsupported vector index type"):
            create_vector_index(postgres_dialect, "documents", "embedding",
                                index_type="btree").to_sql()

    def test_halfvec_l1_opclass(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            metric="l1", index_type="hnsw", kind="halfvec",
        )
        sql, params = expr.to_sql()
        assert "halfvec_l1_ops" in sql

    def test_bit_hamming_opclass(self, postgres_dialect):
        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            metric="hamming", index_type="hnsw", kind="bit",
        )
        sql, params = expr.to_sql()
        assert "bit_hamming_ops" in sql

    def test_bit_jaccard_ivfflat_is_refused(self, postgres_dialect):
        with pytest.raises(ValueError, match="does not support"):
            create_vector_index(
                postgres_dialect, "documents", "embedding",
                metric="jaccard", index_type="ivfflat", kind="bit",
            ).to_sql()

    def test_sparsevec_ivfflat_is_refused(self, postgres_dialect):
        with pytest.raises(ValueError, match="does not support"):
            create_vector_index(
                postgres_dialect, "documents", "embedding",
                metric="l2", index_type="ivfflat", kind="sparsevec",
            ).to_sql()

    def test_expression_index_binary_quantize(self, postgres_dialect):
        from rhosocial.activerecord.backend.expression import Column
        from rhosocial.activerecord.backend.impl.postgres.functions import (
            binary_quantize,
        )

        expr = binary_quantize(
            postgres_dialect, Column(postgres_dialect, "embedding"),
            bit_dimensions=3,
        )
        index = create_vector_index(
            postgres_dialect, "documents", expr,
            metric="hamming", index_type="hnsw", kind="bit",
        )
        sql, params = index.to_sql()
        assert (
            'USING HNSW ((BINARY_QUANTIZE("embedding")::BIT(3)) '
            "bit_hamming_ops)"
        ) in sql

    def test_partial_index_and_concurrent(self, postgres_dialect):
        from rhosocial.activerecord.backend.expression import Column, Parameter, predicates

        expr = create_vector_index(
            postgres_dialect, "documents", "embedding",
            metric="l2", where=predicates.ComparisonPredicate(
                postgres_dialect, "=", Column(postgres_dialect, "tenant"),
                Parameter(postgres_dialect, "acme"),
            ), concurrent=True,
        )
        sql, params = expr.to_sql()
        assert "CREATE INDEX CONCURRENTLY" in sql
        assert 'WHERE "tenant" = %s' in sql
