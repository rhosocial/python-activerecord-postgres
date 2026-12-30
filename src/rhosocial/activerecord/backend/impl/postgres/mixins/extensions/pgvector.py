# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pgvector.py
"""pgvector capability probes and query/index formatters.

The nodes only carry arguments; validation and SQL assembly happen here.
"""

from typing import Tuple

from rhosocial.activerecord.backend.expression import Column, Parameter, QueryStatement
from rhosocial.activerecord.backend.expression.value_types import AllColumnsWildcard
from rhosocial.activerecord.backend.expression.sources import Subquery
from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.expression.operators import (
    ArithmeticOperation,
    BinaryExpression,
)
from rhosocial.activerecord.backend.expression.query_parts import (
    LimitOffsetClause,
    OrderByClause,
)

from ...expression.statements.ddl import (
    PostgresCreateIndexExpression,
    PostgresIndexType,
    PostgresVectorIndexExpression,
    PostgresVectorSearchExpression,
    PostgresVectorDistanceExpression,
)
from ...functions.pgvector import (
    DISTANCE_OPERATORS,
    OPCLASSES,
    _as_operand,
    _validate_kind,
    _validate_metric,
    vector_cosine_similarity,
    vector_inner_product_similarity,
    vector_distance,
)

#: Column alias the distance operator is projected under, per metric.
_DISTANCE_ALIAS = {
    "cosine": "cosine_distance",
    "l2": "l2_distance",
    "ip": "inner_product",
    "l1": "l1_distance",
    "hamming": "hamming_distance",
    "jaccard": "jaccard_distance",
}

#: Metrics whose ``1 - distance`` form is meaningful; the binary metrics have
#: no complementary similarity in the extension's public surface.
_SIMILARITY_ALIAS = {
    "cosine": "cosine_similarity",
    "l2": "l2_similarity",
    "ip": "inner_product_similarity",
}

#: Access methods each metric can be indexed with. IVFFlat does not serve
#: sparse vectors (the extension's supported-type list stops at vector,
#: halfvec and bit), and it has no L1/Jaccard opclass.
_INDEX_SUPPORT = {
    "vector": {
        "hnsw": ("cosine", "l2", "ip", "l1"),
        "ivfflat": ("cosine", "l2", "ip"),
    },
    "halfvec": {
        "hnsw": ("cosine", "l2", "ip", "l1"),
        "ivfflat": ("cosine", "l2", "ip"),
    },
    "bit": {
        "hnsw": ("hamming", "jaccard"),
        "ivfflat": ("hamming",),
    },
    "sparsevec": {
        "hnsw": ("cosine", "l2", "ip", "l1"),
    },
}


def _kind_name(value) -> str:
    """Read a family name off a node field, refusing an unknown one by name."""
    return _validate_kind(value if isinstance(value, str) else str(value))


def _metric_name(value) -> str:
    """Read a metric off a node field, in the spelling the tables use."""
    return (value if isinstance(value, str) else str(value)).strip().lower()


class PostgresPgvectorMixin:
    """pgvector vector similarity search implementation."""

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_pgvector_type(self) -> bool:
        """Whether the ``vector`` type is available (pgvector 0.1+)."""
        return self.check_extension_feature("vector", "type")

    def supports_pgvector_similarity_search(self) -> bool:
        """Whether the distance operators are available (pgvector 0.1+)."""
        return self.check_extension_feature("vector", "similarity_search")

    def supports_pgvector_ivfflat_index(self) -> bool:
        """Whether IVFFlat vector indexes are available (pgvector 0.1+)."""
        return self.check_extension_feature("vector", "ivfflat_index")

    def supports_pgvector_hnsw_index(self) -> bool:
        """Whether pgvector supports HNSW index (requires 0.5.0+)."""
        return self.check_extension_feature("vector", "hnsw_index")

    def supports_pgvector_halfvec_type(self) -> bool:
        """Whether the ``halfvec`` type is available (pgvector 0.5.0+)."""
        return self.check_extension_feature("vector", "halfvec_type")

    def supports_pgvector_sparsevec_type(self) -> bool:
        """Whether the ``sparsevec`` type is available (pgvector 0.7.0+)."""
        return self.check_extension_feature("vector", "sparsevec_type")

    def supports_pgvector_binary_vectors(self) -> bool:
        """Whether binary vectors and the bit distance operators are available (0.7.0+)."""
        return self.check_extension_feature("vector", "binary_vectors")

    def supports_pgvector_l1_distance(self) -> bool:
        """Whether the taxicab (L1) distance operator is available (0.7.0+)."""
        return self.check_extension_feature("vector", "l1_distance")

    def supports_pgvector_halfvec_operators(self) -> bool:
        """Whether halfvec distance/arithmetic operators are available (0.7.0+)."""
        return self.check_extension_feature("vector", "halfvec_operators")

    def supports_pgvector_sparsevec_operators(self) -> bool:
        """Whether sparsevec distance operators are available (0.7.0+)."""
        return self.check_extension_feature("vector", "sparsevec_operators")

    def supports_pgvector_vector_elementwise(self) -> bool:
        """Whether vector element-wise multiplication is available (0.5.0+)."""
        return self.check_extension_feature("vector", "vector_elementwise")

    def supports_pgvector_concat(self) -> bool:
        """Whether vector concatenation is available (0.7.0+)."""
        return self.check_extension_feature("vector", "vector_concat")

    def supports_pgvector_halfvec_aggregates(self) -> bool:
        """Whether AVG / SUM over halfvec are available (0.7.0+)."""
        return self.check_extension_feature("vector", "halfvec_aggregates")

    def supports_pgvector_sparsevec_dims(self) -> bool:
        """Whether vector_dims(sparsevec) is available (1.0.0+)."""
        return self.check_extension_feature("vector", "sparsevec_dims")

    def supports_pgvector_functions(self) -> bool:
        """Whether the vector_norm / l2_normalize / subvector family is available."""
        return self.check_extension_feature("vector", "functions")

    def supports_pgvector_aggregates(self) -> bool:
        """Whether AVG / SUM over vectors are available (0.5.0+)."""
        return self.check_extension_feature("vector", "aggregates")

    def supports_pgvector_binary_quantize(self) -> bool:
        """Whether binary_quantize is available (0.7.0+)."""
        return self.check_extension_feature("vector", "binary_quantize")

    def supports_pgvector_subvector(self) -> bool:
        """Whether subvector is available (0.7.0+)."""
        return self.check_extension_feature("vector", "subvector")

    def supports_pgvector_expression_index(self) -> bool:
        """Whether expression indexes are supported (0.7.0+)."""
        return self.check_extension_feature("vector", "expression_index")

    def supports_pgvector_iterative_scan(self) -> bool:
        """Whether HNSW iterative scans exist (1.0.0+)."""
        return self.check_extension_feature("vector", "iterative_scan")

    def supports_pgvector_vacuum_progress(self) -> bool:
        """Whether vacuum progress for HNSW indexes exists (1.0.0+)."""
        return self.check_extension_feature("vector", "vacuum_progress")

    def format_postgres_vector_distance_expression(
        self, expr: PostgresVectorDistanceExpression
    ) -> Tuple[str, tuple]:
        """Format ``column <op> query`` for the requested metric and family."""
        kind = _kind_name(expr.kind)
        metric = _validate_metric(kind, _metric_name(expr.metric))
        column_expr = Column(self, expr.column) if isinstance(expr.column, str) else expr.column
        query_expr = _as_operand(self, expr.query_vector, kind, expr.dimensions)
        return BinaryExpression(self, DISTANCE_OPERATORS[metric], column_expr, query_expr).to_sql()

    def format_postgres_vector_index_expression(
        self, expr: PostgresVectorIndexExpression
    ) -> Tuple[str, tuple]:
        """Format ``CREATE INDEX`` for one value family and access method."""
        method = PostgresIndexType.normalize(expr.index_type).value
        if method not in ("hnsw", "ivfflat"):
            raise ValueError(
                f"Unsupported vector index type {expr.index_type!r}; "
                "expected 'hnsw' or 'ivfflat'"
            )
        kind = _kind_name(expr.kind)
        metric = _validate_metric(kind, _metric_name(expr.metric))
        supported = _INDEX_SUPPORT[kind].get(method, ())
        if metric not in supported:
            raise ValueError(
                f"{method} does not support the {kind}/{metric} combination; "
                f"supported metrics: {supported or ('none',)}"
            )

        column = expr.column_name
        if isinstance(column, str):
            default_name = f"idx_{expr.table_name}_{column}_{method}"
            opclass = expr.opclass or OPCLASSES[kind][metric]
            opclasses = {column: opclass}
            expression_opclasses = None
        else:
            default_name = f"idx_{expr.table_name}_{method}_expr"
            opclass = expr.opclass or OPCLASSES[kind][metric]
            opclasses = None
            expression_opclasses = [(column, opclass)]
        name = expr.index_name or default_name

        with_options = {}
        if method == "hnsw":
            if expr.m is not None:
                with_options["m"] = expr.m
            if expr.ef_construction is not None:
                with_options["ef_construction"] = expr.ef_construction
        elif kind != "sparsevec" and expr.lists is not None:
            # sparsevec has no IVFFlat support upstream, so no lists parameter.
            with_options["lists"] = expr.lists

        return PostgresCreateIndexExpression(
            self,
            index=Index(self, name),
            table=Table(self, expr.table_name),
            columns=[column],
            index_type=method.upper(),
            if_not_exists=expr.if_not_exists,
            opclasses=opclasses,
            expression_opclasses=expression_opclasses,
            with_options=with_options,
            where=expr.where,
            concurrent=expr.concurrent,
        ).to_sql()

    def format_postgres_vector_search_expression(
        self, expr: PostgresVectorSearchExpression
    ) -> Tuple[str, tuple]:
        """Format a similarity-search ``SELECT`` for one value family."""
        kind = _kind_name(expr.kind)
        metric = _validate_metric(kind, _metric_name(expr.metric))
        if expr.top_k <= 0:
            raise ValueError("top_k must be positive")

        vector_col = Column(self, expr.vector_column)
        distance = vector_distance(
            self,
            vector_col,
            expr.query_vector,
            metric=metric,
            kind=kind,
            dimensions=expr.dimensions,
        )
        select = (
            [AllColumnsWildcard(self)]
            if expr.columns is None
            else [Column(self, c) if isinstance(c, str) else c for c in expr.columns]
        )
        if expr.include_distance:
            select.append(Subquery(self, distance).as_(_DISTANCE_ALIAS[metric]))
        if expr.include_similarity:
            select.append(
                self._vector_similarity(
                    metric, kind, vector_col, expr.query_vector, expr.dimensions
                ).as_(_SIMILARITY_ALIAS[metric])
            )

        return QueryStatement(
            dialect=self,
            select=select,
            from_=Table(self, expr.table),
            where=expr.where,
            order_by=OrderByClause(self, [distance]),
            limit_offset=LimitOffsetClause(self, limit=expr.top_k),
        ).to_sql()

    def _vector_similarity(self, metric, kind, vector_col, query_vector, dimensions):
        """The similarity expression for a metric, or a refusal by name.

        A metric with no similarity form raises rather than silently omitting
        the column the caller asked for.
        """
        if metric not in _SIMILARITY_ALIAS:
            raise ValueError(
                f"metric '{metric}' has no similarity form; set " "include_similarity=False"
            )
        if metric == "cosine":
            return vector_cosine_similarity(
                self, vector_col, query_vector, kind=kind, dimensions=dimensions
            )
        if metric == "ip":
            return vector_inner_product_similarity(
                self, vector_col, query_vector, kind=kind, dimensions=dimensions
            )
        # l2 similarity is ``1 - distance``; the operator must be grouped, so
        # it goes through ``Subquery`` rather than into the arithmetic node.
        distance = vector_distance(
            self,
            vector_col,
            query_vector,
            metric=metric,
            kind=kind,
            dimensions=dimensions,
        )
        return ArithmeticOperation(self, "sub", Parameter(self, 1), Subquery(self, distance))
