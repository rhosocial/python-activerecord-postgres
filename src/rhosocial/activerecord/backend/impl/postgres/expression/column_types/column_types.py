# src/rhosocial/activerecord/backend/impl/postgres/expression/column_types/column_types.py
"""PostgreSQL's own column classes.

A column class is an *operation surface*: it says what a value held in a column
can be asked to do. Core narrows by the Python type (``str`` -> StringColumn,
``dict`` -> JSONColumn), and those classes deliberately promise only what every
backend can execute. PostgreSQL carries value families the framework does not
have a core class for -- text search, ``jsonpath``, hstore, LSN, the object
identifiers -- and richer spellings for the ones it does (PostGIS, the range
operators, ``macaddr``).

This module is where those names live, so a model can choose one explicitly::

    Annotated[Point, UseColumnType(PostgresGeometryColumn())]

Each class inherits the core class that already carries the right operation
floor (``PostgresGeometryColumn(GeometryColumn)``), or ``ColumnBase`` when the
family has no core class at all (text search, hstore, LSN). The server's own
operations -- ``ST_Distance``, ``@>``, ``justify_hours`` -- are added here as
they are measured; until then the class states the same floor the core class
does, which is the honest minimum rather than a promise the server refuses.

``POSTGRES_SPECIFIC_COLUMN_TYPES`` in :mod:`.mixins.column_type` keys these by the
value class they answer for, so a field annotated with one of PostgreSQL's own
value types resolves without a declaration.
"""

from typing import TYPE_CHECKING, Optional

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.column_types import (
    BitStringColumn,
    ColumnBase,
    GeometryColumn,
    IntegerColumn,
    MacAddressColumn,
    MultirangeColumn,
    NumericColumn,
    RangeColumn,
    VectorColumn,
    XMLColumn,
)

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.operators import (
        ArithmeticOperation,
        BinaryExpression,
        UnaryExpression,
    )
    from rhosocial.activerecord.backend.expression.functions import (
        AvgFunction,
        FunctionCall,
        SumFunction,
    )


#: Capability switches this module may require, each paired with the reader
#: that binds its method on a dialect. The key is the identity reported on
#: refusal; the reader is written out so no switch is discovered by spelling.
_CAPABILITY_SWITCHES = {
    "supports_postgis_spatial_functions": (
        lambda dialect: dialect.supports_postgis_spatial_functions
    ),
    "supports_pgvector_similarity_search": (
        lambda dialect: dialect.supports_pgvector_similarity_search
    ),
    "supports_pgvector_l1_distance": (
        lambda dialect: dialect.supports_pgvector_l1_distance
    ),
    "supports_pgvector_binary_vectors": (
        lambda dialect: dialect.supports_pgvector_binary_vectors
    ),
    "supports_pgvector_halfvec_operators": (
        lambda dialect: dialect.supports_pgvector_halfvec_operators
    ),
    "supports_pgvector_sparsevec_operators": (
        lambda dialect: dialect.supports_pgvector_sparsevec_operators
    ),
    "supports_pgvector_functions": lambda dialect: dialect.supports_pgvector_functions,
    "supports_pgvector_aggregates": lambda dialect: dialect.supports_pgvector_aggregates,
    "supports_pgvector_halfvec_aggregates": (
        lambda dialect: dialect.supports_pgvector_halfvec_aggregates
    ),
    "supports_pgvector_binary_quantize": (
        lambda dialect: dialect.supports_pgvector_binary_quantize
    ),
    "supports_pgvector_subvector": lambda dialect: dialect.supports_pgvector_subvector,
    "supports_pgvector_vector_elementwise": (
        lambda dialect: dialect.supports_pgvector_vector_elementwise
    ),
    "supports_pgvector_concat": lambda dialect: dialect.supports_pgvector_concat,
    "supports_pgvector_sparsevec_dims": (
        lambda dialect: dialect.supports_pgvector_sparsevec_dims
    ),
    "supports_range_operators": lambda dialect: dialect.supports_range_operators,
    "supports_range_functions": lambda dialect: dialect.supports_range_functions,
    "supports_multirange": lambda dialect: dialect.supports_multirange,
    "supports_hstore_operators": lambda dialect: dialect.supports_hstore_operators,
}


def _require(dialect, switch: str) -> None:
    """Fail loudly, and by name, when the server does not answer a capability.

    A column method must never format an operator the server has no switch
    for: that would produce SQL which fails on the first query, with the error
    pointing at the column instead of at the missing capability.
    """
    reader = _CAPABILITY_SWITCHES.get(switch)
    if reader is None:
        raise UnsupportedFeatureError(
            type(dialect).__name__,
            switch,
            f"{switch} is not a capability this column can require",
        )
    if not reader(dialect)():
        raise UnsupportedFeatureError(
            type(dialect).__name__,
            switch,
            f"this operation needs the {switch}() capability",
        )


class PostgresGeometryColumn(GeometryColumn):
    """A column holding a PostgreSQL geometric value (point, line, box, ...).

    Seven server geometric types and the PostGIS ``geometry`` wrapper share one
    operation surface here. ``ST_Distance`` and the overlap operators are the
    server's own spellings and are added to this class as they are measured.
    """

    def distance_to(self, other) -> "BinaryExpression":
        """``col <-> other``: the distance between two geometric values.

        ``<->`` is the one geometric operator every native geometric type
        answers (point, line, lseg, box, path, polygon, circle), so it is safe
        on this shared class.
        """
        from ...functions.geometric import geometry_distance

        return geometry_distance(self._dialect, self, other)


class PostgresAreaGeometryColumn(PostgresGeometryColumn):
    """A geometry column whose value can contain and overlap another value.

    ``@>`` / ``<@`` / ``&&`` exist for boxes, polygons and circles, not for
    points, lines or segments. Keeping them on this narrower class means a
    ``Point`` field cannot offer an operator the server would refuse.
    """

    def contains(self, other) -> "BinaryExpression":
        """``col @> other``: whether this geometry contains the other."""
        from ...functions.geometric import geometry_contains

        return geometry_contains(self._dialect, self, other)

    def contained_by(self, other) -> "BinaryExpression":
        """``col <@ other``: whether this geometry is contained by the other."""
        from ...functions.geometric import geometry_contained_by

        return geometry_contained_by(self._dialect, self, other)

    def overlaps(self, other) -> "BinaryExpression":
        """``col && other``: whether the two geometries overlap."""
        from ...functions.geometric import geometry_overlaps

        return geometry_overlaps(self._dialect, self, other)


class PostgresPostgisGeometryColumn(PostgresGeometryColumn):
    """A ``geometry`` column backed by the PostGIS extension.

    The ``ST_*`` functions are an extension's surface, not the core server's,
    so they live on this subclass and are gated on
    ``supports_postgis_spatial_functions()``. A field annotated with the
    PostGIS wrapper value class resolves here; a plain geometric type keeps
    the built-in operators only.
    """

    def st_distance(self, other, use_spheroid: bool = False) -> "FunctionCall":
        """``ST_Distance(col, other[, use_spheroid])``."""
        _require(self._dialect, "supports_postgis_spatial_functions")
        from ...functions.postgis import st_distance

        return st_distance(self._dialect, self, other, use_spheroid)

    def st_contains(self, other) -> "FunctionCall":
        """``ST_Contains(col, other)``."""
        _require(self._dialect, "supports_postgis_spatial_functions")
        from ...functions.postgis import st_contains

        return st_contains(self._dialect, self, other)

    def st_within(self, other) -> "FunctionCall":
        """``ST_Within(col, other)``."""
        _require(self._dialect, "supports_postgis_spatial_functions")
        from ...functions.postgis import st_within

        return st_within(self._dialect, self, other)

    def st_intersects(self, other) -> "FunctionCall":
        """``ST_Intersects(col, other)``."""
        _require(self._dialect, "supports_postgis_spatial_functions")
        from ...functions.postgis import st_intersects

        return st_intersects(self._dialect, self, other)

    def st_area(self) -> "FunctionCall":
        """``ST_Area(col)``."""
        _require(self._dialect, "supports_postgis_spatial_functions")
        from ...functions.postgis import st_area

        return st_area(self._dialect, self)

    def st_length(self) -> "FunctionCall":
        """``ST_Length(col)``."""
        _require(self._dialect, "supports_postgis_spatial_functions")
        from ...functions.postgis import st_length

        return st_length(self._dialect, self)


class PostgresPgvectorColumn(VectorColumn):
    """Shared pgvector operation surface for dense and sparse vector columns.

    Concrete classes set :attr:`_kind`; the factories then produce operands
    and casts of that family. Every operation is gated on the extension
    capability that introduced it, so an older server refuses by name rather
    than formatting SQL it cannot execute.
    """

    _kind = "vector"
    _feature = "supports_pgvector_similarity_search"

    def distance(self, other, metric: str = "cosine") -> "BinaryExpression":
        """``col <op> other`` for any metric the family supports."""
        _require(self._dialect, self._feature)
        from ...functions.pgvector import vector_distance

        return vector_distance(
            self._dialect, self, other, metric=metric, kind=self._kind
        )

    def l2_distance(self, other) -> "BinaryExpression":
        """``col <-> other``: Euclidean distance."""
        return self.distance(other, metric="l2")

    def cosine_distance(self, other) -> "BinaryExpression":
        """``col <=> other``: cosine distance."""
        return self.distance(other, metric="cosine")

    def inner_product(self, other) -> "BinaryExpression":
        """``col <#> other``: negative inner product."""
        return self.distance(other, metric="ip")

    def l1_distance(self, other) -> "BinaryExpression":
        """``col <+> other``: taxicab distance (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_l1_distance")
        from ...functions.pgvector import vector_l1_distance

        return vector_l1_distance(self._dialect, self, other, kind=self._kind)

    def cosine_similarity(self, other) -> "ArithmeticOperation":
        """``1 - (col <=> other)``: cosine similarity."""
        _require(self._dialect, self._feature)
        from ...functions.pgvector import vector_cosine_similarity

        return vector_cosine_similarity(
            self._dialect, self, other, kind=self._kind
        )

    def inner_product_similarity(self, other) -> "ArithmeticOperation":
        """``(col <#> other) * -1``: positive inner product."""
        _require(self._dialect, self._feature)
        from ...functions.pgvector import vector_inner_product_similarity

        return vector_inner_product_similarity(
            self._dialect, self, other, kind=self._kind
        )

    def dims(self) -> "FunctionCall":
        """``vector_dims(col)``."""
        gate = (
            "supports_pgvector_sparsevec_dims"
            if self._kind == "sparsevec"
            else "supports_pgvector_functions"
        )
        _require(self._dialect, gate)
        from ...functions.pgvector import vector_dims

        return vector_dims(self._dialect, self, kind=self._kind)

    def norm(self) -> "FunctionCall":
        """Euclidean norm: ``vector_norm`` for vector, ``l2_norm`` otherwise."""
        gate = (
            "supports_pgvector_functions"
            if self._kind == "vector"
            else self._feature
        )
        _require(self._dialect, gate)
        from ...functions.pgvector import l2_norm, vector_norm

        if self._kind == "vector":
            return vector_norm(self._dialect, self, kind=self._kind)
        return l2_norm(self._dialect, self, kind=self._kind)

    def normalize(self) -> "FunctionCall":
        """``l2_normalize(col)`` (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_subvector")
        from ...functions.pgvector import l2_normalize

        return l2_normalize(self._dialect, self, kind=self._kind)

    def subvector(self, start: int, count: int) -> "FunctionCall":
        """``subvector(col, start, count)`` (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_subvector")
        from ...functions.pgvector import subvector

        return subvector(self._dialect, self, start, count, kind=self._kind)


class PostgresVectorColumn(PostgresPgvectorColumn):
    """A column holding a pgvector ``vector`` value.

    ``vector`` answers every distance operator, element-wise arithmetic,
    concatenation, the aggregate functions and binary quantization.
    """

    _kind = "vector"

    def add(self, other) -> "BinaryExpression":
        """``col + other``: element-wise addition."""
        _require(self._dialect, "supports_pgvector_similarity_search")
        from ...functions.pgvector import vector_add

        return vector_add(self._dialect, self, other, kind=self._kind)

    def subtract(self, other) -> "BinaryExpression":
        """``col - other``: element-wise subtraction."""
        _require(self._dialect, "supports_pgvector_similarity_search")
        from ...functions.pgvector import vector_subtract

        return vector_subtract(self._dialect, self, other, kind=self._kind)

    def multiply(self, other) -> "BinaryExpression":
        """``col * other``: element-wise multiplication (pgvector 0.5+)."""
        _require(self._dialect, "supports_pgvector_vector_elementwise")
        from ...functions.pgvector import vector_multiply

        return vector_multiply(self._dialect, self, other, kind=self._kind)

    def concat(self, other) -> "BinaryExpression":
        """``col || other``: concatenation (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_concat")
        from ...functions.pgvector import vector_concat

        return vector_concat(self._dialect, self, other, kind=self._kind)

    def binary_quantize(self, bit_dimensions: Optional[int] = None) -> "FunctionCall":
        """``binary_quantize(col)``, optionally cast to ``bit(n)`` (0.7+)."""
        _require(self._dialect, "supports_pgvector_binary_quantize")
        from ...functions.pgvector import binary_quantize

        return binary_quantize(
            self._dialect, self, kind=self._kind,
            bit_dimensions=bit_dimensions,
        )

    def avg(self, distinct: bool = False) -> "AvgFunction":
        """``AVG(col)`` over a vector column (pgvector 0.5+)."""
        _require(self._dialect, "supports_pgvector_aggregates")
        from ...functions.pgvector import vector_avg

        return vector_avg(self._dialect, self, distinct, kind=self._kind)

    def sum(self, distinct: bool = False) -> "SumFunction":
        """``SUM(col)`` over a vector column (pgvector 0.5+)."""
        _require(self._dialect, "supports_pgvector_aggregates")
        from ...functions.pgvector import vector_sum

        return vector_sum(self._dialect, self, distinct, kind=self._kind)


class PostgresHalfvecColumn(PostgresPgvectorColumn):
    """A column holding a pgvector ``halfvec`` value (pgvector 0.5+).

    The type exists from 0.5.0, but its distance and arithmetic operators
    arrived in 0.7.0; those methods are gated on
    ``supports_pgvector_halfvec_operators``.
    """

    _kind = "halfvec"
    _feature = "supports_pgvector_halfvec_operators"

    def add(self, other) -> "BinaryExpression":
        """``col + other``: element-wise addition (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_halfvec_operators")
        from ...functions.pgvector import vector_add

        return vector_add(self._dialect, self, other, kind=self._kind)

    def subtract(self, other) -> "BinaryExpression":
        """``col - other``: element-wise subtraction (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_halfvec_operators")
        from ...functions.pgvector import vector_subtract

        return vector_subtract(self._dialect, self, other, kind=self._kind)

    def multiply(self, other) -> "BinaryExpression":
        """``col * other``: element-wise multiplication (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_halfvec_operators")
        from ...functions.pgvector import vector_multiply

        return vector_multiply(self._dialect, self, other, kind=self._kind)

    def concat(self, other) -> "BinaryExpression":
        """``col || other``: concatenation (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_halfvec_operators")
        from ...functions.pgvector import vector_concat

        return vector_concat(self._dialect, self, other, kind=self._kind)

    def binary_quantize(self, bit_dimensions: Optional[int] = None) -> "FunctionCall":
        """``binary_quantize(col)``, optionally cast to ``bit(n)`` (0.7+)."""
        _require(self._dialect, "supports_pgvector_binary_quantize")
        from ...functions.pgvector import binary_quantize

        return binary_quantize(
            self._dialect, self, kind=self._kind,
            bit_dimensions=bit_dimensions,
        )

    def avg(self, distinct: bool = False) -> "AvgFunction":
        """``AVG(col)`` over a halfvec column (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_halfvec_aggregates")
        from ...functions.pgvector import vector_avg

        return vector_avg(self._dialect, self, distinct, kind=self._kind)

    def sum(self, distinct: bool = False) -> "SumFunction":
        """``SUM(col)`` over a halfvec column (pgvector 0.7+)."""
        _require(self._dialect, "supports_pgvector_halfvec_aggregates")
        from ...functions.pgvector import vector_sum

        return vector_sum(self._dialect, self, distinct, kind=self._kind)


class PostgresSparsevecColumn(PostgresPgvectorColumn):
    """A column holding a pgvector ``sparsevec`` value (pgvector 0.7+).

    The sparse family answers the four dense distances but has no arithmetic
    operators, no binary quantization, and no AVG / SUM.
    """

    _kind = "sparsevec"
    _feature = "supports_pgvector_sparsevec_operators"


class PostgresRangeColumn(RangeColumn):
    """A column holding a native PostgreSQL range (``int4range``, ...).

    ``@>`` / ``<@`` / ``&&`` and ``lower()`` / ``upper()`` are PostgreSQL's own;
    they are added here as the range family is completed.
    """

    def contains(self, other) -> "BinaryExpression":
        """``col @> other``: does the range contain the element or range?"""
        _require(self._dialect, "supports_range_operators")
        from ...functions.range import range_contains

        return range_contains(self._dialect, self, other)

    def contained_by(self, other) -> "BinaryExpression":
        """``col <@ other``."""
        _require(self._dialect, "supports_range_operators")
        from ...functions.range import range_contained_by

        return range_contained_by(self._dialect, self, other)

    def overlaps(self, other) -> "BinaryExpression":
        """``col && other``."""
        _require(self._dialect, "supports_range_operators")
        from ...functions.range import range_overlaps

        return range_overlaps(self._dialect, self, other)

    def is_empty(self) -> "FunctionCall":
        """``ISEMPTY(col)``."""
        _require(self._dialect, "supports_range_functions")
        from ...functions.range import range_is_empty

        return range_is_empty(self._dialect, self)

    def lower(self) -> "FunctionCall":
        """``LOWER(col)``."""
        _require(self._dialect, "supports_range_functions")
        from ...functions.range import range_lower

        return range_lower(self._dialect, self)

    def upper(self) -> "FunctionCall":
        """``UPPER(col)``."""
        _require(self._dialect, "supports_range_functions")
        from ...functions.range import range_upper

        return range_upper(self._dialect, self)


class PostgresMultirangeColumn(MultirangeColumn):
    """A column holding a native PostgreSQL multirange."""

    def contains(self, other) -> "BinaryExpression":
        """``col @> other``."""
        _require(self._dialect, "supports_multirange")
        from ...functions.range import multirange_contains

        return multirange_contains(self._dialect, self, other)

    def contained_by(self, other) -> "BinaryExpression":
        """``col <@ other``."""
        _require(self._dialect, "supports_multirange")
        from ...functions.range import multirange_is_contained_by

        return multirange_is_contained_by(self._dialect, self, other)

    def overlaps(self, other) -> "BinaryExpression":
        """``col && other``."""
        _require(self._dialect, "supports_multirange")
        from ...functions.range import multirange_overlaps

        return multirange_overlaps(self._dialect, self, other)


class PostgresBitStringColumn(BitStringColumn):
    """A column holding ``bit`` / ``varbit``.

    PostgreSQL spells exclusive-or ``#`` where MySQL spells it ``^``, so the
    bitwise family lives on this class rather than on the shared one.
    """

    def bit_and(self, other) -> "BinaryExpression":
        """``col & other``."""
        from ...functions.bit_string import bit_and

        return bit_and(self._dialect, self, other)

    def bit_or(self, other) -> "BinaryExpression":
        """``col | other``."""
        from ...functions.bit_string import bit_or

        return bit_or(self._dialect, self, other)

    def bit_xor(self, other) -> "BinaryExpression":
        """``col # other`` -- PostgreSQL's spelling of bitwise XOR."""
        from ...functions.bit_string import bit_xor

        return bit_xor(self._dialect, self, other)

    def bit_not(self) -> "UnaryExpression":
        """``~ col``."""
        from ...functions.bit_string import bit_not

        return bit_not(self._dialect, self)

    def bit_length(self) -> "FunctionCall":
        """``BIT_LENGTH(col)``, not the generic ``LENGTH``."""
        from ...functions.bit_string import bit_length_func

        return bit_length_func(self._dialect, self)

    def bit_count(self) -> "FunctionCall":
        """``BIT_COUNT(col)``: the number of set bits."""
        from ...functions.bit_string import bit_count

        return bit_count(self._dialect, self)

    def shift_left(self, n: int) -> "BinaryExpression":
        """``col << n``."""
        from ...functions.bit_string import bit_shift_left

        return bit_shift_left(self._dialect, self, n)

    def shift_right(self, n: int) -> "BinaryExpression":
        """``col >> n``."""
        from ...functions.bit_string import bit_shift_right

        return bit_shift_right(self._dialect, self, n)

    def hamming_distance(self, other) -> "BinaryExpression":
        """``col <~> other``: Hamming distance for pgvector binary vectors."""
        _require(self._dialect, "supports_pgvector_binary_vectors")
        from ...functions.pgvector import vector_hamming_distance

        return vector_hamming_distance(self._dialect, self, other)

    def jaccard_distance(self, other) -> "BinaryExpression":
        """``col <%> other``: Jaccard distance for pgvector binary vectors."""
        _require(self._dialect, "supports_pgvector_binary_vectors")
        from ...functions.pgvector import vector_jaccard_distance

        return vector_jaccard_distance(self._dialect, self, other)


class PostgresTextSearchColumn(ColumnBase):
    """A column holding ``tsvector`` or ``tsquery``.

    ``to_tsvector`` / ``to_tsquery`` / ``@@`` are PostgreSQL's; no core class
    models a text-search value, so this class starts from the column surface.
    """

    def matches(self, query) -> "BinaryExpression":
        """``col @@ query``: does the vector match the query?"""
        from ...functions.text_search import ts_matches

        return ts_matches(self._dialect, self, query)

    def rank(self, query, weights=None) -> "FunctionCall":
        """``ts_rank(col, query[, weights])``: the relevance of the match."""
        from ...functions.text_search import ts_rank

        return ts_rank(self._dialect, self, query, weights)

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this column."""
        return "format_column"


class PostgresJsonPathColumn(ColumnBase):
    """A column holding ``jsonpath``.

    The type has no core counterpart: it is a path expression, not a document,
    so it neither navigates like JSON nor compares like text.
    """

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this column."""
        return "format_column"


class PostgresHstoreColumn(ColumnBase):
    """A column holding ``hstore``: a key/value map.

    The ``->`` accessor and the ``@>`` containment operator belong here; the
    class starts from the column surface.
    """

    def exist(self, key) -> "FunctionCall":
        """``EXIST(col, key)``: whether the key is present, even with NULL."""
        _require(self._dialect, "supports_hstore_operators")
        from rhosocial.activerecord.backend.expression import Parameter
        from ...functions.hstore import hstore_exist

        return hstore_exist(self._dialect, self, Parameter(self._dialect, key))

    def defined(self, key) -> "FunctionCall":
        """``DEFINED(col, key)``: whether the key is present and non-NULL."""
        _require(self._dialect, "supports_hstore_operators")
        from rhosocial.activerecord.backend.expression import Parameter
        from ...functions.hstore import hstore_defined

        return hstore_defined(self._dialect, self, Parameter(self._dialect, key))

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this column."""
        return "format_column"


class PostgresXmlColumn(XMLColumn):
    """A column holding PostgreSQL ``xml``.

    Inherits the core XML surface: casting and null tests, but no comparison --
    ``xml = xml`` is refused by this server too.
    """


class PostgresMacAddressColumn(MacAddressColumn):
    """A column holding ``macaddr`` or ``macaddr8``."""


class PostgresMoneyColumn(NumericColumn):
    """A column holding ``money``.

    It inherits the numeric surface, which is what the server gives it, and the
    currency/locale facts stay with the DDL layer.
    """


class PostgresIdentifierColumn(IntegerColumn):
    """A column holding an object identifier (``oid``, ``regclass``, ``xid``, ...).

    The registry names are OID aliases, so they carry the whole-number surface
    while the spelling of the declaration is the DDL layer's job.
    """


class PostgresLsnColumn(ColumnBase):
    """A column holding ``pg_lsn``: a log sequence number.

    The type compares and subtracts like a number, but it is a position in the
    write-ahead log rather than a value to compute with, so no core numeric
    surface is claimed here.
    """

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this column."""
        return "format_column"


__all__ = [
    "PostgresGeometryColumn",
    "PostgresAreaGeometryColumn",
    "PostgresPostgisGeometryColumn",
    "PostgresVectorColumn",
    "PostgresHalfvecColumn",
    "PostgresSparsevecColumn",
    "PostgresRangeColumn",
    "PostgresMultirangeColumn",
    "PostgresBitStringColumn",
    "PostgresTextSearchColumn",
    "PostgresJsonPathColumn",
    "PostgresHstoreColumn",
    "PostgresXmlColumn",
    "PostgresMacAddressColumn",
    "PostgresMoneyColumn",
    "PostgresIdentifierColumn",
    "PostgresLsnColumn",
]
