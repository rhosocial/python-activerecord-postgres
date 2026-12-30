# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/vector.py
"""pgvector query/index nodes — argument bags only, no validation."""

from typing import Any, List, Optional

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression


class PostgresVectorIndexExpression(BaseExpression):
    """A ``CREATE INDEX`` request for one pgvector value family.

    ``column_name`` is a column name, or an expression node when the index is
    a functional one (``binary_quantize(embedding)::bit(3)``,
    ``subvector(embedding, 1, 3)::vector(3)``, ``embedding::halfvec(3)``).
    ``kind`` names the family the operator class comes from and ``opclass``
    overrides that choice; ``where`` / ``concurrent`` carry the partial-index
    and concurrent-create options the generic statement already accepts.
    """

    def __init__(
        self,
        dialect,
        table_name,
        column_name="embedding",
        metric="cosine",
        index_type="hnsw",
        index_name=None,
        m=None,
        ef_construction=None,
        lists=None,
        if_not_exists=True,
        kind="vector",
        opclass=None,
        where=None,
        concurrent=False,
    ):
        super().__init__(dialect)
        self.table_name = table_name
        self.column_name = column_name
        self.metric = metric
        self.index_type = index_type
        self.index_name = index_name
        self.m = m
        self.ef_construction = ef_construction
        self.lists = lists
        self.if_not_exists = if_not_exists
        self.kind = kind
        self.opclass = opclass
        self.where = where
        self.concurrent = concurrent

    @property
    def format_method(self) -> str:
        return "format_postgres_vector_index_expression"


class PostgresVectorSearchExpression(BaseExpression):
    """A similarity-search query over one pgvector value family."""

    def __init__(
        self,
        dialect,
        table,
        query_vector,
        metric="cosine",
        top_k=10,
        vector_column="embedding",
        columns=None,
        where=None,
        include_distance=True,
        include_similarity=False,
        kind="vector",
        dimensions=None,
    ):
        super().__init__(dialect)
        self.table = table
        self.query_vector = query_vector
        self.metric = metric
        self.top_k = top_k
        self.vector_column = vector_column
        self.columns: Optional[List[Any]] = columns
        self.where = where
        self.include_distance = include_distance
        self.include_similarity = include_similarity
        self.kind = kind
        self.dimensions = dimensions

    @property
    def format_method(self) -> str:
        return "format_postgres_vector_search_expression"


class PostgresVectorDistanceExpression(BaseExpression):
    """A distance operator chosen at format time from the raw metric name."""

    def __init__(
        self,
        dialect,
        column,
        query_vector,
        metric="cosine",
        kind="vector",
        dimensions=None,
    ):
        super().__init__(dialect)
        self.column = column
        self.query_vector = query_vector
        self.metric = metric
        self.kind = kind
        self.dimensions = dimensions

    @property
    def format_method(self) -> str:
        return "format_postgres_vector_distance_expression"


__all__ = [
    "PostgresVectorDistanceExpression",
    "PostgresVectorIndexExpression",
    "PostgresVectorSearchExpression",
]
