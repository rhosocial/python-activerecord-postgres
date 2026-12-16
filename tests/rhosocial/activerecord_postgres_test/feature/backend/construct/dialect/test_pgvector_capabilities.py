# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_pgvector_capabilities.py
"""Version gates for the pgvector extension protocol."""

import pytest

from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.mixins.extension import (
    PostgresExtensionMixin,
)

KNOWN_EXTENSIONS = PostgresExtensionMixin.KNOWN_EXTENSIONS


PGVECTOR_FEATURE_VERSIONS = {
    "type": "0.1",
    "similarity_search": "0.1",
    "ivfflat_index": "0.1",
    "hnsw_index": "0.5.0",
    "halfvec_type": "0.5.0",
    "sparsevec_type": "0.7.0",
    "halfvec_operators": "0.7.0",
    "sparsevec_operators": "0.7.0",
    "vector_elementwise": "0.5.0",
    "vector_concat": "0.7.0",
    "binary_vectors": "0.7.0",
    "l1_distance": "0.7.0",
    "functions": "0.5.0",
    "aggregates": "0.5.0",
    "halfvec_aggregates": "0.7.0",
    "binary_quantize": "0.7.0",
    "subvector": "0.7.0",
    "sparsevec_dims": "1.0.0",
    "expression_index": "0.7.0",
    "iterative_scan": "1.0.0",
    "vacuum_progress": "1.0.0",
}


class TestPgvectorFeatureTable:
    def test_known_extension_declares_every_feature(self):
        features = KNOWN_EXTENSIONS["vector"]["features"]
        assert set(features) == set(PGVECTOR_FEATURE_VERSIONS)
        for name, minimum in PGVECTOR_FEATURE_VERSIONS.items():
            assert features[name]["min_version"] == minimum


class TestPgvectorProtocolGates:
    """Every gate answers through check_extension_feature with its own name."""

    @pytest.mark.parametrize(
        "method,feature",
        [
            ("supports_pgvector_type", "type"),
            ("supports_pgvector_similarity_search", "similarity_search"),
            ("supports_pgvector_ivfflat_index", "ivfflat_index"),
            ("supports_pgvector_hnsw_index", "hnsw_index"),
            ("supports_pgvector_halfvec_type", "halfvec_type"),
            ("supports_pgvector_sparsevec_type", "sparsevec_type"),
            ("supports_pgvector_halfvec_operators", "halfvec_operators"),
            ("supports_pgvector_sparsevec_operators", "sparsevec_operators"),
            ("supports_pgvector_vector_elementwise", "vector_elementwise"),
            ("supports_pgvector_concat", "vector_concat"),
            ("supports_pgvector_binary_vectors", "binary_vectors"),
            ("supports_pgvector_l1_distance", "l1_distance"),
            ("supports_pgvector_functions", "functions"),
            ("supports_pgvector_aggregates", "aggregates"),
            ("supports_pgvector_halfvec_aggregates", "halfvec_aggregates"),
            ("supports_pgvector_binary_quantize", "binary_quantize"),
            ("supports_pgvector_subvector", "subvector"),
            ("supports_pgvector_sparsevec_dims", "sparsevec_dims"),
            ("supports_pgvector_expression_index", "expression_index"),
            ("supports_pgvector_iterative_scan", "iterative_scan"),
            ("supports_pgvector_vacuum_progress", "vacuum_progress"),
        ],
    )
    def test_gate_delegates(self, monkeypatch, method, feature):
        dialect = PostgresDialect()
        monkeypatch.setattr(
            dialect,
            "check_extension_feature",
            lambda extension, name: extension == "vector" and name == feature,
        )
        assert getattr(dialect, method)() is True
