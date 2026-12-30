# src/rhosocial/activerecord/backend/impl/postgres/functions/vector_search.py
"""pgvector factories — argument collection only.

Validation and SQL assembly live in ``PostgresPgvectorMixin`` formatters.
"""

from typing import List, Optional, Union

from rhosocial.activerecord.backend.expression.bases import BaseExpression
from rhosocial.activerecord.backend.expression.bases.bases import SQLPredicate

from ..expression.statements.ddl import (
    PostgresVectorIndexExpression,
    PostgresVectorSearchExpression,
)


def vector_search(
    dialect,
    table: str,
    query_vector,
    metric: str = "cosine",
    top_k: int = 10,
    *,
    kind: str = "vector",
    dimensions: Optional[int] = None,
    vector_column: str = "embedding",
    columns: Optional[List[Union[str, BaseExpression]]] = None,
    where=None,
    include_distance: bool = True,
    include_similarity: bool = False,
) -> PostgresVectorSearchExpression:
    """Collect arguments for a pgvector similarity search.

    Args:
        dialect: The SQL dialect instance.
        table: Table name to search.
        query_vector: Query value (pgvector value object, list, mapping,
            string, or expression).
        metric: Distance metric, narrowed by *kind*.
        top_k: Number of nearest neighbors to return (LIMIT).
        kind: ``vector`` | ``halfvec`` | ``sparsevec`` | ``bit``.
        dimensions: Optional dimension for string/mapping query values.
        vector_column: Vector column name.
        columns: Select list; strings become columns, expressions pass through.
        where: Optional filter predicate (e.g. tenant/permission scoping).
        include_distance: Include an aliased distance column in SELECT.
        include_similarity: Include a similarity column where the metric has
            one; asking for a metric without a similarity form raises rather
            than silently omitting the column.
    """
    return PostgresVectorSearchExpression(
        dialect,
        table,
        query_vector,
        metric,
        top_k,
        vector_column=vector_column,
        columns=columns,
        where=where,
        include_distance=include_distance,
        include_similarity=include_similarity,
        kind=kind,
        dimensions=dimensions,
    )


def create_vector_index(
    dialect,
    table_name: str,
    column_name: Union[str, BaseExpression] = "embedding",
    metric: str = "cosine",
    index_type: str = "hnsw",
    *,
    kind: str = "vector",
    index_name: Optional[str] = None,
    opclass: Optional[str] = None,
    m: Optional[int] = None,
    ef_construction: Optional[int] = None,
    lists: Optional[int] = None,
    if_not_exists: bool = True,
    where: Optional[SQLPredicate] = None,
    concurrent: bool = False,
) -> PostgresVectorIndexExpression:
    """Collect arguments for a pgvector index.

    Args:
        dialect: The SQL dialect instance.
        table_name: Table name.
        column_name: Column name, or an expression for an expression index
            (``binary_quantize(embedding)::bit(3)``,
            ``subvector(embedding, 1, 3)::vector(3)``, ``embedding::halfvec(3)``).
        metric: Distance metric, narrowed by *kind* and *index_type*.
        index_type: Access method — ``hnsw`` | ``ivfflat``.
        kind: Value family — ``vector`` | ``halfvec`` | ``bit`` | ``sparsevec``.
        index_name: Optional index name (auto-generated if omitted).
        opclass: Explicit operator class; defaults to the family/metric opclass.
        m: HNSW max connections per layer.
        ef_construction: HNSW dynamic candidate list size.
        lists: IVFFlat number of lists.
        if_not_exists: Add IF NOT EXISTS.
        where: Partial-index predicate.
        concurrent: Create with CONCURRENTLY (PostgreSQL 11+).

    Note:
        IVFFlat requires the table to contain data before the index can be
        created (HNSW has no such requirement). Create the index after
        inserting rows when using ``index_type='ivfflat'``.
    """
    return PostgresVectorIndexExpression(
        dialect,
        table_name,
        column_name,
        metric,
        index_type,
        index_name=index_name,
        m=m,
        ef_construction=ef_construction,
        lists=lists,
        if_not_exists=if_not_exists,
        kind=kind,
        opclass=opclass,
        where=where,
        concurrent=concurrent,
    )


__all__ = ["vector_search", "create_vector_index"]
