# src/rhosocial/activerecord/backend/impl/postgres/functions/pgvector.py
"""
PostgreSQL pgvector expression factories.

This module covers the surfaces the extension documents for its value
families:

- ``vector`` — dense single-precision vectors.
- ``halfvec`` — dense half-precision vectors.
- ``bit`` — pgvector's binary vectors, stored in the server's own ``BIT(n)``.
- ``sparsevec`` — sparse index/value vectors.

Every factory returns an expression node from the core Expression/Dialect
architecture; none returns a string. Operators are represented by
``BinaryExpression``, functions by ``FunctionCall``, aggregates by the core
``AvgFunction`` / ``SumFunction`` nodes, and type construction by
``CastExpression``.

pgvector Documentation: https://github.com/pgvector/pgvector

The vector types require the pgvector extension:
    CREATE EXTENSION IF NOT EXISTS vector;

NOTE: The raw operator factories treat plain string arguments as literal
values, NOT column references. Pass ``Column(dialect, name)`` (or use
``vector_distance``) to reference a vector column.
"""

from typing import TYPE_CHECKING, Iterable, List, Mapping, Optional, Tuple, Union

from rhosocial.activerecord.backend.expression.functions import (
    AvgFunction,
    CastExpression,
    FunctionCall,
    SumFunction,
)
from rhosocial.activerecord.backend.expression.sources import Subquery
from rhosocial.activerecord.backend.expression.value_types import Parameter
from rhosocial.activerecord.backend.expression.bases import BaseExpression
from rhosocial.activerecord.backend.expression.operators import (
    ArithmeticOperation,
    BinaryExpression,
)
from rhosocial.activerecord.backend.impl.postgres.type_values.bit_string import (
    PostgresBitString,
)
from rhosocial.activerecord.backend.impl.postgres.type_values.pgvector import (
    PostgresHalfvec,
    PostgresSparseVector,
    PostgresVector,
)
from rhosocial.activerecord.backend.impl.postgres.expression.types import (
    PostgresBitType,
    PostgresHalfvecType,
    PostgresSparsevecType,
    PostgresVectorType,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


#: Value families the extension defines.
VECTOR_KINDS = ("vector", "halfvec", "bit", "sparsevec")

#: Distance operators by metric. Bit vectors only answer the last two; the
#: dense and sparse families answer the first four.
DISTANCE_OPERATORS = {
    "cosine": "<=>",
    "l2": "<->",
    "ip": "<#>",
    "l1": "<+>",
    "hamming": "<~>",
    "jaccard": "<%>",
}

DENSE_METRICS = ("cosine", "l2", "ip", "l1")
BIT_METRICS = ("hamming", "jaccard")

KIND_METRICS = {
    "vector": DENSE_METRICS,
    "halfvec": DENSE_METRICS,
    "sparsevec": DENSE_METRICS,
    "bit": BIT_METRICS,
}

#: SQL function names for each metric, as the extension declares them.
METRIC_FUNCTIONS = {
    "cosine": "cosine_distance",
    "l2": "l2_distance",
    "ip": "inner_product",
    "l1": "l1_distance",
    "hamming": "hamming_distance",
    "jaccard": "jaccard_distance",
}

#: pgvector operator classes by value family and metric.
OPCLASSES = {
    "vector": {
        "cosine": "vector_cosine_ops",
        "l2": "vector_l2_ops",
        "ip": "vector_ip_ops",
        "l1": "vector_l1_ops",
    },
    "halfvec": {
        "cosine": "halfvec_cosine_ops",
        "l2": "halfvec_l2_ops",
        "ip": "halfvec_ip_ops",
        "l1": "halfvec_l1_ops",
    },
    "sparsevec": {
        "cosine": "sparsevec_cosine_ops",
        "l2": "sparsevec_l2_ops",
        "ip": "sparsevec_ip_ops",
        "l1": "sparsevec_l1_ops",
    },
    "bit": {
        "hamming": "bit_hamming_ops",
        "jaccard": "bit_jaccard_ops",
    },
}


def _validate_kind(kind: str) -> str:
    """Normalise a value family name, refusing an unknown one by name."""
    kind = kind.lower()
    if kind not in VECTOR_KINDS:
        raise ValueError(f"Unsupported pgvector kind '{kind}'; expected one of {VECTOR_KINDS}")
    return kind


def _validate_metric(kind: str, metric: str) -> str:
    """Normalise a metric and refuse one the family does not answer."""
    kind = _validate_kind(kind)
    metric = metric.lower()
    if metric not in KIND_METRICS[kind]:
        raise ValueError(
            f"Unsupported {kind} metric '{metric}'; expected one of " f"{KIND_METRICS[kind]}"
        )
    return metric


def _value_type(dialect: "SQLDialectBase", kind: str, dimensions: Optional[int]):
    """The SQL type a literal of *kind* is cast to."""
    if kind == "vector":
        return PostgresVectorType(dialect, dimensions or 0)
    if kind == "halfvec":
        return PostgresHalfvecType(dialect, dimensions or 0)
    if kind == "sparsevec":
        return PostgresSparsevecType(dialect, dimensions or 0)
    return PostgresBitType(dialect, dimensions)


def _typed_literal(
    dialect: "SQLDialectBase",
    text: str,
    kind: str,
    dimensions: Optional[int],
) -> "BaseExpression":
    """The value text as a value node, cast to the type it spells.

    ``Parameter`` is the value node: it carries the value and the
    bind-or-inline flag, and the casting operation is not part of it
    (expression-dialect §4.3 -- a value node declares no result type).
    The cast is therefore its own node, created here once instead of being
    chained onto the literal at each call site.
    """
    return CastExpression(dialect, Parameter(dialect, text), _value_type(dialect, kind, dimensions))


def _dense_values(value) -> Optional[List[float]]:
    """The component list of a dense value, or ``None`` for anything else."""
    if isinstance(value, (PostgresVector, PostgresHalfvec)):
        return value.values
    if isinstance(value, (list, tuple)):
        if value and all(isinstance(v, (int, float)) for v in value):
            return list(value)
    return None


def _as_operand(
    dialect: "SQLDialectBase",
    value,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> "BaseExpression":
    """Coerce a Python value to an expression of the requested family.

    An expression passes through. pgvector value objects carry their own
    dimension; a dense list infers it from its length. A bare string stays a
    literal (the extension can infer its type from the operator's other side),
    and is cast only when a dimension was supplied explicitly.
    """
    kind = _validate_kind(kind)
    if isinstance(value, BaseExpression):
        return value

    if kind in ("vector", "halfvec"):
        values = _dense_values(value)
        if values is not None:
            if kind == "vector":
                vec = PostgresVector(values, dimensions)
            else:
                vec = PostgresHalfvec(values, dimensions)
            return _typed_literal(dialect, vec.to_postgres_string(), kind, vec.dimensions)
        if isinstance(value, str):
            if dimensions is not None:
                return _typed_literal(dialect, value, kind, dimensions)
            return Parameter(dialect, value)
        raise TypeError(f"Cannot use {type(value).__name__} as a {kind} operand")

    if kind == "sparsevec":
        if isinstance(value, PostgresSparseVector):
            return _typed_literal(dialect, value.to_postgres_string(), kind, value.dimensions)
        if isinstance(value, Mapping):
            if dimensions is None:
                raise ValueError("a sparsevec mapping needs dimensions to know the index space")
            vec = PostgresSparseVector.from_dict(value, dimensions)
            return _typed_literal(dialect, vec.to_postgres_string(), kind, vec.dimensions)
        if isinstance(value, str):
            if dimensions is not None:
                return _typed_literal(dialect, value, kind, dimensions)
            return Parameter(dialect, value)
        raise TypeError(f"Cannot use {type(value).__name__} as a sparsevec operand")

    # bit
    if isinstance(value, PostgresBitString):
        bits = value.bits
        length = dimensions if dimensions is not None else value.length
    elif isinstance(value, str):
        bits = value
        length = dimensions
    else:
        raise TypeError(f"Cannot use {type(value).__name__} as a bit vector operand")
    if length is not None:
        return _typed_literal(dialect, bits, kind, length)
    return Parameter(dialect, bits)


def _as_function_arg(
    dialect: "SQLDialectBase",
    value,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> "BaseExpression":
    """Function arguments accept the same values as operator operands."""
    return _as_operand(dialect, value, kind, dimensions)


# === Distance Operators ===


def vector_l2_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
) -> BinaryExpression:
    """L2 (Euclidean) distance operator: ``left <-> right``."""
    return BinaryExpression(
        dialect,
        "<->",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_cosine_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
) -> BinaryExpression:
    """Cosine distance operator: ``left <=> right``."""
    return BinaryExpression(
        dialect,
        "<=>",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_inner_product(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
) -> BinaryExpression:
    """Negative inner product operator: ``left <#> right``.

    pgvector returns the negative inner product so the operator can serve an
    ascending index scan; use :func:`vector_inner_product_similarity` for the
    positive value.
    """
    return BinaryExpression(
        dialect,
        "<#>",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_l1_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
) -> BinaryExpression:
    """Taxicab (L1) distance operator: ``left <+> right`` (pgvector 0.7+)."""
    return BinaryExpression(
        dialect,
        "<+>",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_hamming_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    dimensions: Optional[int] = None,
) -> BinaryExpression:
    """Hamming distance operator for binary vectors: ``left <~> right``."""
    return BinaryExpression(
        dialect,
        "<~>",
        _as_operand(dialect, left, "bit", dimensions),
        _as_operand(dialect, right, "bit", dimensions),
    )


def vector_jaccard_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    dimensions: Optional[int] = None,
) -> BinaryExpression:
    """Jaccard distance operator for binary vectors: ``left <%> right``."""
    return BinaryExpression(
        dialect,
        "<%>",
        _as_operand(dialect, left, "bit", dimensions),
        _as_operand(dialect, right, "bit", dimensions),
    )


def vector_distance(
    dialect: "SQLDialectBase",
    column: Union[str, "BaseExpression"],
    query_vector,
    metric: str = "cosine",
    kind: str = "vector",
    dimensions: Optional[int] = None,
):
    """Collect arguments for a vector distance operator; the formatter dispatches.

    A plain string ``column`` is wrapped in ``Column`` (a column reference),
    so passing a column name is safe.

    Args:
        dialect: The SQL dialect instance.
        column: Vector column name (string) or column expression.
        query_vector: The query value, list, mapping, or expression.
        metric: Distance metric supported by *kind*.
        kind: ``vector`` | ``halfvec`` | ``sparsevec`` | ``bit``.
        dimensions: Optional dimension for string and mapping operands.
    """
    from ..expression.statements.ddl import PostgresVectorDistanceExpression

    return PostgresVectorDistanceExpression(dialect, column, query_vector, metric, kind, dimensions)


# === Similarity ===


def vector_cosine_similarity(
    dialect: "SQLDialectBase",
    column: Union[str, "BaseExpression"],
    query_vector,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> ArithmeticOperation:
    """Cosine similarity expression: ``1 - (column <=> query_vector)``.

    This converts cosine distance to cosine similarity by subtracting
    from 1. A similarity of 1.0 means identical direction.
    """
    cosine_dist = vector_distance(
        dialect,
        column,
        query_vector,
        metric="cosine",
        kind=kind,
        dimensions=dimensions,
    )
    # ``ArithmeticOperation`` only parenthesizes an ``ArithmeticOperation``
    # operand; a ``BinaryExpression`` carrying ``<=>`` is not one, so without
    # this wrapper it formats ``1 - col <=> x`` and the server reads that as
    # ``(1 - col) <=> x``. ``Subquery`` supplies the parentheses as a typed
    # node and keeps the bind parameters unchanged.
    grouped_dist = Subquery(dialect, cosine_dist)
    one = Parameter(dialect, 1)
    return ArithmeticOperation(dialect, "sub", one, grouped_dist)


def vector_inner_product_similarity(
    dialect: "SQLDialectBase",
    column: Union[str, "BaseExpression"],
    query_vector,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> ArithmeticOperation:
    """Inner-product similarity expression: ``(column <#> query) * -1``.

    The operator returns the negative inner product, so the value of the
    inner product itself is its negation.
    """
    inner = vector_distance(
        dialect,
        column,
        query_vector,
        metric="ip",
        kind=kind,
        dimensions=dimensions,
    )
    grouped_inner = Subquery(dialect, inner)
    minus_one = Parameter(dialect, -1)
    return ArithmeticOperation(dialect, "mul", grouped_inner, minus_one)


# === Element-wise operators ===


def vector_add(dialect: "SQLDialectBase", left, right, kind: str = "vector") -> BinaryExpression:
    """``left + right``: element-wise addition (vector / halfvec)."""
    return BinaryExpression(
        dialect,
        "+",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_subtract(
    dialect: "SQLDialectBase", left, right, kind: str = "vector"
) -> BinaryExpression:
    """``left - right``: element-wise subtraction (vector / halfvec)."""
    return BinaryExpression(
        dialect,
        "-",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_multiply(
    dialect: "SQLDialectBase", left, right, kind: str = "vector"
) -> BinaryExpression:
    """``left * right``: element-wise multiplication (pgvector 0.5+)."""
    return BinaryExpression(
        dialect,
        "*",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


def vector_concat(dialect: "SQLDialectBase", left, right, kind: str = "vector") -> BinaryExpression:
    """``left || right``: concatenate two vectors (pgvector 0.7+)."""
    return BinaryExpression(
        dialect,
        "||",
        _as_operand(dialect, left, kind),
        _as_operand(dialect, right, kind),
    )


# === Functions ===


def vector_dims(
    dialect: "SQLDialectBase",
    value,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``vector_dims(value)``: number of dimensions.

    The ``sparsevec`` overload arrived in pgvector 1.0.
    """
    return FunctionCall(
        dialect,
        "vector_dims",
        _as_function_arg(dialect, value, kind, dimensions),
    )


def vector_norm(
    dialect: "SQLDialectBase",
    value,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``vector_norm(value)``: Euclidean norm of a dense vector."""
    return FunctionCall(
        dialect,
        "vector_norm",
        _as_function_arg(dialect, value, kind, dimensions),
    )


def l2_norm(
    dialect: "SQLDialectBase",
    value,
    kind: str = "halfvec",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``l2_norm(value)``: Euclidean norm of a halfvec or sparsevec."""
    return FunctionCall(
        dialect,
        "l2_norm",
        _as_function_arg(dialect, value, kind, dimensions),
    )


def l2_normalize(
    dialect: "SQLDialectBase",
    value,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``l2_normalize(value)``: normalize by the Euclidean norm."""
    return FunctionCall(
        dialect,
        "l2_normalize",
        _as_function_arg(dialect, value, kind, dimensions),
    )


def _distance_function(dialect, name, left, right, kind, dimensions=None):
    """Create ``name(left, right)`` with both arguments of one family."""
    return FunctionCall(
        dialect,
        name,
        _as_function_arg(dialect, left, kind, dimensions),
        _as_function_arg(dialect, right, kind, dimensions),
    )


def l2_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``l2_distance(left, right)``: Euclidean distance as a function."""
    return _distance_function(dialect, "l2_distance", left, right, kind, dimensions)


def cosine_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``cosine_distance(left, right)``: cosine distance as a function."""
    return _distance_function(dialect, "cosine_distance", left, right, kind, dimensions)


def inner_product(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``inner_product(left, right)``: positive inner product as a function."""
    return _distance_function(dialect, "inner_product", left, right, kind, dimensions)


def l1_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``l1_distance(left, right)``: taxicab distance as a function."""
    return _distance_function(dialect, "l1_distance", left, right, kind, dimensions)


def hamming_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``hamming_distance(left, right)``: binary-vector Hamming distance."""
    return _distance_function(dialect, "hamming_distance", left, right, "bit", dimensions)


def jaccard_distance(
    dialect: "SQLDialectBase",
    left,
    right,
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``jaccard_distance(left, right)``: binary-vector Jaccard distance."""
    return _distance_function(dialect, "jaccard_distance", left, right, "bit", dimensions)


def subvector(
    dialect: "SQLDialectBase",
    value,
    start: int,
    count: int,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> FunctionCall:
    """``subvector(value, start, count)``: a window of the input vector.

    ``start`` is one-based; ``count`` must be positive. Postgres raises on
    out-of-range windows, so those bounds are not judged here.
    """
    if start < 1:
        raise ValueError("subvector start is one-based and must be at least 1")
    if count < 1:
        raise ValueError("subvector count must be positive")
    return FunctionCall(
        dialect,
        "subvector",
        _as_function_arg(dialect, value, kind, dimensions),
        Parameter(dialect, start),
        Parameter(dialect, count),
    )


def vector_avg(
    dialect: "SQLDialectBase",
    operand,
    distinct: bool = False,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> AvgFunction:
    """``AVG(operand)`` over a vector or halfvec column."""
    return AvgFunction(dialect, _as_function_arg(dialect, operand, kind, dimensions), distinct)


def vector_sum(
    dialect: "SQLDialectBase",
    operand,
    distinct: bool = False,
    kind: str = "vector",
    dimensions: Optional[int] = None,
) -> SumFunction:
    """``SUM(operand)`` over a vector or halfvec column (pgvector 0.5+)."""
    return SumFunction(dialect, _as_function_arg(dialect, operand, kind, dimensions), distinct)


# === Type construction ===


def vector_literal(
    dialect: "SQLDialectBase",
    values: List[float],
    dimensions: Optional[int] = None,
) -> "BaseExpression":
    """Construct a ``vector`` literal with its type cast.

    Example:
        >>> expr = vector_literal(d, [1.0, 2.0, 3.0])
        >>> # Produces: '[1.0, 2.0, 3.0]'::vector(3)
    """
    vec = PostgresVector(values=values, dimensions=dimensions)
    return _typed_literal(dialect, vec.to_postgres_string(), "vector", vec.dimensions)


def halfvec_literal(
    dialect: "SQLDialectBase",
    values: List[float],
    dimensions: Optional[int] = None,
) -> "BaseExpression":
    """Construct a ``halfvec`` literal with its type cast."""
    vec = PostgresHalfvec(values=values, dimensions=dimensions)
    return _typed_literal(dialect, vec.to_postgres_string(), "halfvec", vec.dimensions)


def sparsevec_literal(
    dialect: "SQLDialectBase",
    entries: Union[Mapping[int, float], Iterable[Tuple[int, float]]],
    dimensions: int,
) -> "BaseExpression":
    """Construct a ``sparsevec`` literal with its type cast."""
    vec = PostgresSparseVector(entries=entries, dimensions=dimensions)
    return _typed_literal(dialect, vec.to_postgres_string(), "sparsevec", vec.dimensions)


def bit_vector_literal(
    dialect: "SQLDialectBase",
    bits: Union[str, PostgresBitString],
    dimensions: Optional[int] = None,
) -> "BaseExpression":
    """Construct a binary-vector literal cast to ``BIT(n)``.

    Binary vectors are the server's ``bit`` type; a length is required for the
    cast, and is taken from ``PostgresBitString.length`` when omitted.
    """
    if isinstance(bits, PostgresBitString):
        text = bits.bits
        length = dimensions if dimensions is not None else bits.length
    else:
        text = bits
        length = dimensions
    if length is None:
        raise ValueError("bit vector literal needs dimensions")
    return _typed_literal(dialect, text, "bit", length)


def binary_quantize(
    dialect: "SQLDialectBase",
    value,
    kind: str = "vector",
    dimensions: Optional[int] = None,
    bit_dimensions: Optional[int] = None,
) -> "BaseExpression":
    """``binary_quantize(value)``: quantize a dense vector to bits (0.7+).

    ``bit_dimensions``, when given, adds the ``::bit(n)`` cast the index and
    distance examples use.
    """
    call = FunctionCall(
        dialect,
        "binary_quantize",
        _as_function_arg(dialect, value, kind, dimensions),
    )
    if bit_dimensions is None:
        return call
    return CastExpression(dialect, call, PostgresBitType(dialect, bit_dimensions))


__all__ = [
    "VECTOR_KINDS",
    "DENSE_METRICS",
    "BIT_METRICS",
    "KIND_METRICS",
    "DISTANCE_OPERATORS",
    "METRIC_FUNCTIONS",
    "OPCLASSES",
    "vector_l2_distance",
    "vector_cosine_distance",
    "vector_inner_product",
    "vector_l1_distance",
    "vector_hamming_distance",
    "vector_jaccard_distance",
    "vector_distance",
    "vector_cosine_similarity",
    "vector_inner_product_similarity",
    "vector_add",
    "vector_subtract",
    "vector_multiply",
    "vector_concat",
    "vector_dims",
    "vector_norm",
    "l2_norm",
    "l2_normalize",
    "l2_distance",
    "cosine_distance",
    "inner_product",
    "l1_distance",
    "hamming_distance",
    "jaccard_distance",
    "subvector",
    "vector_avg",
    "vector_sum",
    "vector_literal",
    "halfvec_literal",
    "sparsevec_literal",
    "bit_vector_literal",
    "binary_quantize",
]
