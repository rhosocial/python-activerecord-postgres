# src/rhosocial/activerecord/backend/impl/postgres/type_values/pgvector.py
"""
PostgreSQL pgvector value types.

This module provides Python representations for the value families the
pgvector extension stores:

- ``PostgresVector`` — ``vector(n)``, single-precision components.
- ``PostgresHalfvec`` — ``halfvec(n)``, half-precision components.
- ``PostgresSparseVector`` — ``sparsevec(n)``, a sparse index/value map.
- ``bit`` values reuse :class:`PostgresBitString`, because pgvector's binary
  vectors are the server's own ``bit(n)`` type rather than a new one.

pgvector Documentation: https://github.com/pgvector/pgvector

The vector types require the pgvector extension:
    CREATE EXTENSION IF NOT EXISTS vector;
"""

from dataclasses import dataclass
from typing import Dict, Iterable, List, Mapping, Optional, Tuple, Union


def _format_values(values: Iterable[float]) -> str:
    """Format a dense component list in pgvector's text form."""
    return "[{}]".format(", ".join(str(v) for v in values))


def _parse_values(value: str) -> List[float]:
    """Parse pgvector's dense ``[v1,v2,...]`` text form."""
    value = value.strip()
    if not value.startswith("[") or not value.endswith("]"):
        raise ValueError(f"Invalid vector format: {value!r}")

    inner = value[1:-1].strip()
    if not inner:
        raise ValueError("Empty vector")

    parts = inner.split(",")
    try:
        return [float(part.strip()) for part in parts]
    except ValueError as exc:
        raise ValueError(f"Invalid vector component: {exc}") from exc


@dataclass(frozen=True)
class PostgresVector:
    """PostgreSQL pgvector ``vector`` type representation.

    Stores a vector as a list of float values with optional dimension
    validation. This type maps to the PostgreSQL ``vector`` type provided
    by the pgvector extension.

    Attributes:
        values: List of float values representing the vector components.
        dimensions: Number of dimensions. When not provided, automatically
            inferred from the length of values.

    Examples:
        >>> v = PostgresVector([1.0, 2.0, 3.0])
        >>> v.values
        [1.0, 2.0, 3.0]
        >>> v.dimensions
        3
        >>> v.to_postgres_string()
        '[1.0, 2.0, 3.0]'
        >>> PostgresVector.from_postgres_string('[1.0,2.0,3.0]')
        PostgresVector(values=[1.0, 2.0, 3.0], dimensions=3)
    """

    values: List[float]
    dimensions: Optional[int] = None

    def __post_init__(self):
        if not self.values:
            raise ValueError("Vector must have at least one dimension")
        if self.dimensions is not None and len(self.values) != self.dimensions:
            raise ValueError(f"Expected {self.dimensions} dimensions, got {len(self.values)}")
        if self.dimensions is None:
            object.__setattr__(self, "dimensions", len(self.values))

    def to_postgres_string(self) -> str:
        """Convert to PostgreSQL vector literal format ``[v1, v2, v3]``."""
        return _format_values(self.values)

    @classmethod
    def from_postgres_string(cls, value: str) -> "PostgresVector":
        """Parse from PostgreSQL vector string format ``[v1,v2,v3]``."""
        return cls(values=_parse_values(value))

    def to_sql_literal(self) -> str:
        """Convert to SQL literal with type cast ``[..]::vector(N)``."""
        return f"{self.to_postgres_string()}::vector({self.dimensions})"

    def __str__(self) -> str:
        return self.to_postgres_string()

    def __repr__(self) -> str:
        return f"PostgresVector(values={self.values}, dimensions={self.dimensions})"

    def __eq__(self, other) -> bool:
        if isinstance(other, PostgresVector):
            return self.values == other.values
        if isinstance(other, list):
            return self.values == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(tuple(self.values))

    def __len__(self) -> int:
        return len(self.values)


@dataclass(frozen=True)
class PostgresHalfvec:
    """PostgreSQL pgvector ``halfvec`` type representation.

    Components are half-precision floats on the server. The text form is the
    same ``[v1, v2, ...]`` as ``vector``; only the cast differs.

    Attributes:
        values: List of float values representing the vector components.
        dimensions: Number of dimensions, inferred from values when omitted.

    Examples:
        >>> PostgresHalfvec([1.0, 2.0, 3.0]).to_sql_literal()
        '[1.0, 2.0, 3.0]::halfvec(3)'
    """

    values: List[float]
    dimensions: Optional[int] = None

    def __post_init__(self):
        if not self.values:
            raise ValueError("Halfvec must have at least one dimension")
        if self.dimensions is not None and len(self.values) != self.dimensions:
            raise ValueError(f"Expected {self.dimensions} dimensions, got {len(self.values)}")
        if self.dimensions is None:
            object.__setattr__(self, "dimensions", len(self.values))

    def to_postgres_string(self) -> str:
        """Convert to pgvector's dense text form."""
        return _format_values(self.values)

    @classmethod
    def from_postgres_string(cls, value: str) -> "PostgresHalfvec":
        """Parse from pgvector's dense text form."""
        return cls(values=_parse_values(value))

    def to_sql_literal(self) -> str:
        """Convert to SQL literal with type cast ``[..]::halfvec(N)``."""
        return f"{self.to_postgres_string()}::halfvec({self.dimensions})"

    def __str__(self) -> str:
        return self.to_postgres_string()

    def __repr__(self) -> str:
        return f"PostgresHalfvec(values={self.values}, dimensions={self.dimensions})"

    def __eq__(self, other) -> bool:
        if isinstance(other, PostgresHalfvec):
            return self.values == other.values
        if isinstance(other, list):
            return self.values == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(tuple(self.values))

    def __len__(self) -> int:
        return len(self.values)


SparseEntries = Union[Mapping[int, float], Iterable[Tuple[int, float]]]


def _normalise_sparse_entries(
    entries: SparseEntries, dimensions: int
) -> Tuple[Tuple[int, float], ...]:
    """Validate and canonicalise a sparse index/value map.

    Indices are one-based, as in SQL arrays and in pgvector's own text form;
    duplicate indices are refused rather than silently overwriting one value
    with the other.
    """
    pairs = entries.items() if isinstance(entries, Mapping) else entries
    prepared: List[Tuple[int, float]] = []
    seen: Dict[int, float] = {}
    for raw_index, raw_value in pairs:
        if isinstance(raw_index, bool) or not isinstance(raw_index, int):
            raise TypeError(f"sparse vector index must be int, got {type(raw_index).__name__}")
        if raw_index < 1:
            raise ValueError(f"sparse vector indices start at 1, got {raw_index}")
        if raw_index > dimensions:
            raise ValueError(f"sparse vector index {raw_index} exceeds dimensions {dimensions}")
        if raw_index in seen:
            raise ValueError(f"duplicate sparse vector index: {raw_index}")
        value = float(raw_value)
        seen[raw_index] = value
        prepared.append((raw_index, value))
    prepared.sort(key=lambda pair: pair[0])
    return tuple(prepared)


@dataclass(frozen=True)
class PostgresSparseVector:
    """PostgreSQL pgvector ``sparsevec`` type representation.

    Stores only non-zero components as ``{index:value,...}/dimensions``.
    Indices are one-based and must lie in ``1..dimensions``. A mapping or an
    iterable of ``(index, value)`` pairs is accepted and canonicalised to a
    sorted tuple, so equality does not depend on the caller's ordering.

    Attributes:
        entries: Canonical ``(index, value)`` pairs.
        dimensions: Size of the index space, not the number of stored values.

    Examples:
        >>> PostgresSparseVector({1: 1.0, 3: 2.0, 5: 3.0}, 5).to_postgres_string()
        '{1:1.0,3:2.0,5:3.0}/5'
    """

    entries: Tuple[Tuple[int, float], ...]
    dimensions: int

    def __post_init__(self):
        if isinstance(self.dimensions, bool) or not isinstance(self.dimensions, int):
            raise TypeError(f"dimensions must be int, got {type(self.dimensions).__name__}")
        if self.dimensions < 1:
            raise ValueError("sparse vector must have at least one dimension")
        object.__setattr__(
            self,
            "entries",
            _normalise_sparse_entries(self.entries, self.dimensions),
        )

    @classmethod
    def from_dict(cls, entries: Mapping[int, float], dimensions: int) -> "PostgresSparseVector":
        """Create from a mapping of ``index -> value``."""
        return cls(entries=entries, dimensions=dimensions)

    @classmethod
    def from_postgres_string(cls, value: str) -> "PostgresSparseVector":
        """Parse pgvector's ``{i:v,...}/dimensions`` text form."""
        value = value.strip()
        slash = value.rfind("/")
        if slash < 0:
            raise ValueError(f"Invalid sparsevec format: {value!r}")

        body = value[:slash].strip()
        dimension_text = value[slash + 1 :].strip()
        if not body.startswith("{") or not body.endswith("}"):
            raise ValueError(f"Invalid sparsevec format: {value!r}")
        try:
            dimensions = int(dimension_text)
        except ValueError as exc:
            raise ValueError(f"Invalid sparsevec dimensions: {dimension_text!r}") from exc

        inner = body[1:-1].strip()
        if not inner:
            return cls(entries=(), dimensions=dimensions)

        entries: List[Tuple[int, float]] = []
        for pair in inner.split(","):
            pair = pair.strip()
            if ":" not in pair:
                raise ValueError(f"Invalid sparsevec entry: {pair!r}")
            index_text, raw_value = pair.split(":", 1)
            try:
                index = int(index_text)
                number = float(raw_value)
            except ValueError as exc:
                raise ValueError(f"Invalid sparsevec entry: {pair!r}") from exc
            entries.append((index, number))

        return cls(entries=entries, dimensions=dimensions)

    def to_postgres_string(self) -> str:
        """Convert to pgvector's ``{index:value,...}/dimensions`` form."""
        body = ",".join(f"{index}:{value}" for index, value in self.entries)
        return f"{{{body}}}/{self.dimensions}"

    def to_sql_literal(self) -> str:
        """Convert to SQL literal with type cast ``{..}/N::sparsevec(N)``."""
        return f"{self.to_postgres_string()}::sparsevec({self.dimensions})"

    def __str__(self) -> str:
        return self.to_postgres_string()

    def __repr__(self) -> str:
        return f"PostgresSparseVector(entries={self.entries}, " f"dimensions={self.dimensions})"

    def __eq__(self, other) -> bool:
        if isinstance(other, PostgresSparseVector):
            return self.entries == other.entries and self.dimensions == other.dimensions
        if isinstance(other, dict):
            return dict(self.entries) == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash((self.entries, self.dimensions))

    def __len__(self) -> int:
        return len(self.entries)


__all__ = [
    "PostgresVector",
    "PostgresHalfvec",
    "PostgresSparseVector",
]
