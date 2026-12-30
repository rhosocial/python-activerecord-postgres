# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/partition.py
"""
PostgreSQL DDL expressions: Partition operations.

PostgreSQL Documentation:
- Partitioning: https://www.postgresql.org/docs/current/ddl-partitioning.html
- CREATE TABLE: https://www.postgresql.org/docs/current/sql-createtable.html
- ALTER TABLE: https://www.postgresql.org/docs/current/sql-altertable.html

Version Requirements:
- Partitioning: PostgreSQL 10+
- HASH partitioning, DEFAULT partition: PostgreSQL 11+
- Partition bounds expression: PostgreSQL 12+
- Concurrent ATTACH: unsupported by this implementation
"""

from datetime import date, datetime
from decimal import Decimal
from math import isfinite
from typing import Any, Dict, Iterator, Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression
from rhosocial.activerecord.backend.expression.bases.mixins import AliasableMixin
from rhosocial.activerecord.backend.expression.statements import PartitionClause

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


_UNSUPPORTED = (
    "partition value expressions must be typed, alias-free value nodes "
    "that use the same dialect"
)


def _child_nodes(node: BaseExpression) -> Iterator[BaseExpression]:
    """Walk an expression's direct children without per-class branches."""
    for value in vars(node).values():
        if isinstance(value, BaseExpression):
            yield value
        elif isinstance(value, (list, tuple)):
            for item in value:
                if isinstance(item, BaseExpression):
                    yield item


__all__ = [
    "PostgresPartitionValue",
    "PostgresCreatePartitionStatement",
    "PostgresDetachPartitionStatement",
    "PostgresAttachPartitionStatement",
    "PostgresPartitionMetadataQueryStatement",
    "PostgresPartitionTreeQueryStatement",
]

# ``PARTITION BY {RANGE|LIST|HASH} (...)`` is core's clause: PostgreSQL's
# declarative partitioning shares the generic shape and adds no field, so the
# backend re-exports ``PartitionClause`` instead of declaring an empty subclass
# under its own kind (rules §3: a backend-prefixed shell with no new field is a
# distinction the artifact cannot act on, and two kinds for one concept make a
# reader choose between them for no reason).


class PostgresPartitionValue(BaseExpression):
    """Represents a partition bound value in PostgreSQL DDL.

    Handles the formatting of partition boundary values used in
    FOR VALUES clauses of PARTITION OF and ATTACH PARTITION statements.

    Value handling:
    - ``None`` formats as ``NULL``.
    - RANGE ``MINVALUE`` and ``MAXVALUE`` format as keywords.
    - LIST formats those strings as quoted values.
    - Same-dialect typed expression nodes delegate through their own
      formatters; escape nodes that cannot be replayed are rejected.
    - Other scalar values use a whitelist; arbitrary objects are rejected.

    Delegates to dialect.format_partition_value() for SQL generation.

    Attributes:
        value: The partition bound value or expression.
        partition_type: Optional RANGE, LIST, or HASH context.

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> dialect = PostgresDialect()
        >>> PostgresPartitionValue(dialect=dialect, value=None).to_sql()
        ('NULL', ())
        >>> PostgresPartitionValue(dialect=dialect, value='MAXVALUE').to_sql()
        ('MAXVALUE', ())
        >>> PostgresPartitionValue(dialect=dialect, value='2024-01-01').to_sql()
        ("'2024-01-01'", ())
        >>> PostgresPartitionValue(dialect=dialect, value=42).to_sql()
        ('42', ())
    """

    #: ``None`` is a partition bound value: it formats as the SQL ``NULL``, so
    #: the position carries it rather than missing it.
    NULLABLE_REQUIRED = frozenset({"value"})

    def __init__(
        self,
        dialect: "SQLDialectBase",
        value: Any,
        partition_type: Optional[str] = None,
    ):
        super().__init__(dialect)
        if partition_type is None:
            normalized_type = None
        elif not isinstance(partition_type, str):
            raise TypeError("partition_type must be a string")
        else:
            normalized_type = partition_type.upper()
            if normalized_type not in {"RANGE", "LIST", "HASH"}:
                raise ValueError("partition_type must be RANGE, LIST, or HASH")

        if isinstance(value, BaseExpression):
            if normalized_type == "HASH":
                raise TypeError("HASH partition bounds require modulus and remainder")
            pending = [value]
            seen = set()
            while pending:
                current = pending.pop()
                identity = id(current)
                if identity in seen:
                    continue
                seen.add(identity)
                if not current.REGISTER_BY_DEFAULT:
                    raise TypeError(_UNSUPPORTED)
                if isinstance(current, AliasableMixin) and current.alias is not None:
                    raise ValueError("partition value expressions must not have aliases")
                if current.dialect is not dialect:
                    raise ValueError(
                        "partition value expressions must use the same dialect as PostgresPartitionValue"
                    )
                pending.extend(_child_nodes(current))
        else:
            if isinstance(value, bool):
                raise TypeError("partition value must not be bool")
            if isinstance(value, float) and not isfinite(value):
                raise ValueError("partition value float must be finite")
            if isinstance(value, Decimal) and not value.is_finite():
                raise ValueError("partition value Decimal must be finite")
            if not isinstance(value, (str, int, float, Decimal, date, datetime, type(None))):
                raise TypeError(
                    "partition value must be a supported expression, str, int, float, "
                    f"Decimal, date, datetime, or None, got {type(value).__name__}"
                )
        self.value = value
        self.partition_type = normalized_type

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_partition_value"


class PostgresCreatePartitionStatement(BaseExpression):
    """PostgreSQL CREATE TABLE ... PARTITION OF statement expression.

    Creates a new partition as a child of a partitioned table.
    Supports RANGE, LIST, and HASH partitioning with version-specific features.

    A **DEFAULT** partition -- the catch-all child PostgreSQL keeps for rows no
    other partition accepts -- is its own form of the statement: the synopsis is
    ``CREATE TABLE child PARTITION OF parent DEFAULT``, with no ``FOR VALUES``
    clause at all (``sql-createtable.html``, "Creating a Default Partition"). It
    is expressed by ``is_default=True``, and ``partition_values`` may then be
    omitted; ``partition_values={"default": True}`` is the older spelling and
    still formats, but naming both is refused, because one clause has one source.

    Attributes:
        partition_name: Name of the partition to create.
        parent_table: Name of the parent partitioned table.
        partition_type: Partition type: 'RANGE', 'LIST', or 'HASH'.
        partition_values: Partition bounds values (dict with 'from', 'to' for RANGE,
            list of values for LIST, or modulus/remainder for HASH). ``None`` is
            allowed for a DEFAULT partition.
        schema: Schema name for the partition.
        parent_schema: Optional schema for the parent table.
        partition_clause: Optional child-level PARTITION BY clause.
        tablespace: Tablespace for the partition.
        if_not_exists: Add IF NOT EXISTS clause.
        is_default: When True, format ``PARTITION OF <parent> DEFAULT``.

    Raises:
        TypeError: ``is_default`` is not a bool.
        ValueError: ``is_default`` was given together with
            ``partition_values['default']`` (two spellings of one clause), or
            together with any ``FOR VALUES`` bounds, or for a HASH parent --
            PostgreSQL accepts ``DEFAULT`` only for RANGE and LIST partitioning.

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> dialect = PostgresDialect()
        >>> # RANGE partition
        >>> partition = PostgresCreatePartitionStatement(
        ...     dialect=dialect,
        ...     partition_name="orders_2024_q1",
        ...     parent_table="orders",
        ...     partition_type="RANGE",
        ...     partition_values={"from": "2024-01-01", "to": "2024-04-01"},
        ... )
        >>> sql, params = partition.to_sql()
        >>> sql
        'CREATE TABLE "orders_2024_q1" PARTITION OF "orders" FOR VALUES FROM (\'2024-01-01\') TO (\'2024-04-01\')'

        >>> # LIST partition
        >>> partition = PostgresCreatePartitionStatement(
        ...     dialect=dialect,
        ...     partition_name="orders_active",
        ...     parent_table="orders",
        ...     partition_type="LIST",
        ...     partition_values={"values": ["active", "pending"]},
        ... )

        >>> # DEFAULT (catch-all) partition of a LIST-partitioned parent
        >>> partition = PostgresCreatePartitionStatement(
        ...     dialect=dialect,
        ...     partition_name="orders_default",
        ...     parent_table="orders",
        ...     partition_type="LIST",
        ...     is_default=True,
        ... )

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        partition_name: str,
        parent_table: str,
        partition_type: str,
        partition_values: Optional[Dict[str, Any]] = None,
        schema: Optional[str] = None,
        tablespace: Optional[str] = None,
        if_not_exists: bool = False,
        parent_schema: Optional[str] = None,
        partition_clause: Optional[PartitionClause] = None,
        *,
        is_default: bool = False,
    ):
        super().__init__(dialect)
        if partition_clause is not None:
            if not isinstance(partition_clause, PartitionClause):
                raise TypeError("partition_clause must be a PartitionClause")
            if partition_clause.dialect is not dialect:
                raise ValueError("partition_clause must use the same dialect")
        if not isinstance(is_default, bool):
            raise TypeError(f"is_default must be a bool, got {type(is_default).__name__}")
        values = dict(partition_values) if partition_values is not None else {}
        # One clause, one source: ``is_default`` and the older
        # ``partition_values["default"]`` spelling cannot both be named.
        self.require_exclusive_options(
            is_default, "default" in values, "is_default", "partition_values['default']"
        )
        if is_default:
            bounds = sorted(
                key for key, value in values.items() if key != "default" and value is not None
            )
            if bounds:
                raise ValueError(
                    f"a DEFAULT partition carries no FOR VALUES bounds, but "
                    f"partition_values names {bounds}; pass is_default=True "
                    f"with bounds omitted, or give the partition its bounds"
                )
            if isinstance(partition_type, str) and partition_type.strip().upper() == "HASH":
                raise ValueError(
                    "HASH partitions cannot use DEFAULT: PostgreSQL accepts a "
                    "DEFAULT partition only under RANGE or LIST partitioning"
                )
        self.partition_name = partition_name
        self.parent_table = parent_table
        self.partition_type = partition_type
        self.partition_values = values
        self.schema = schema
        self.parent_schema = parent_schema
        self.partition_clause = partition_clause
        self.tablespace = tablespace
        self.if_not_exists = if_not_exists
        self.is_default = is_default

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_create_partition_statement"


class PostgresDetachPartitionStatement(BaseExpression):
    """PostgreSQL ALTER TABLE ... DETACH PARTITION statement expression.

    Detaches a partition from its parent table without dropping the data.
    The partition becomes an independent regular table.

    Attributes:
        partition_name: Name of the partition to detach.
        parent_table: Name of the parent partitioned table.
        schema: Schema name for the partition.
        concurrently: Perform detach without locks (PG 14+).
        finalize: Finalize concurrent detach (PG 14+).

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> dialect = PostgresDialect()
        >>> detach = PostgresDetachPartitionStatement(
        ...     dialect=dialect,
        ...     partition_name="orders_2023",
        ...     parent_table="orders",
        ...     concurrently=True,
        ... )
        >>> sql, params = detach.to_sql()
        >>> sql
        "ALTER TABLE orders DETACH PARTITION orders_2023 CONCURRENTLY"

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        partition_name: str,
        parent_table: str,
        schema: Optional[str] = None,
        concurrently: bool = False,
        finalize: bool = False,
        parent_schema: Optional[str] = None,
    ):
        super().__init__(dialect)
        self.partition_name = partition_name
        self.parent_table = parent_table
        self.schema = schema
        self.concurrently = concurrently
        self.finalize = finalize
        self.parent_schema = parent_schema

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_detach_partition_statement"


class PostgresAttachPartitionStatement(BaseExpression):
    """PostgreSQL ALTER TABLE ... ATTACH PARTITION statement expression.

    Attaches an existing table as a partition of a partitioned table.
    Concurrent attachment is rejected for every PostgreSQL version.

    Attributes:
        partition_name: Name of the table to attach.
        parent_table: Name of the parent partitioned table.
        partition_type: Partition type: 'RANGE', 'LIST', or 'HASH'.
        partition_values: Partition bounds values.
        schema: Schema name for the partition.
        concurrently: Requests unsupported concurrent attachment.

    Raises:
        UnsupportedFeatureError: If ``concurrently=True``.

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> dialect = PostgresDialect()
        >>> attach = PostgresAttachPartitionStatement(
        ...     dialect=dialect,
        ...     partition_name="orders_2024_q1",
        ...     parent_table="orders",
        ...     partition_type="RANGE",
        ...     partition_values={"from": "2024-01-01", "to": "2024-04-01"},
        ... )
        >>> sql, params = attach.to_sql()
        >>> sql
        "ALTER TABLE orders ATTACH PARTITION orders_2024_q1 FOR VALUES FROM ('2024-01-01') TO ('2024-04-01')"

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        partition_name: str,
        parent_table: str,
        partition_type: str,
        partition_values: Dict[str, Any],
        schema: Optional[str] = None,
        concurrently: bool = False,
        parent_schema: Optional[str] = None,
    ):
        super().__init__(dialect)
        self.partition_name = partition_name
        self.parent_table = parent_table
        self.partition_type = partition_type
        self.partition_values = partition_values
        self.schema = schema
        self.concurrently = concurrently
        self.parent_schema = parent_schema

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_attach_partition_statement"


class PostgresPartitionMetadataQueryStatement(BaseExpression):
    """PostgreSQL partition metadata query expression.

    This expression creates the public metadata query used by tests and provider
    code to inspect a partitioned parent table through PostgreSQL catalogs. It
    keeps catalog SQL construction behind the Expression-Dialect protocol
    boundary instead of embedding raw SQL in tests.
    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        parent_table: str,
        schema: Optional[str] = None,
        *,
        include_partitions: bool = True,
    ):
        super().__init__(dialect)
        if not parent_table:
            raise ValueError("parent_table must not be empty")
        self.parent_table = parent_table
        self.schema = schema
        self.include_partitions = include_partitions

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_partition_metadata_query_statement"


class PostgresPartitionTreeQueryStatement(BaseExpression):
    """PostgreSQL catalog query for the whole partition subtree.

    ``PostgresPartitionMetadataQueryStatement`` answers one level: the parent's
    partition key and its direct children. Nested PostgreSQL trees need the
    descendants too, and a maintenance report needs the level, the parent name,
    the server's bound text, and a size/row estimate. This expression creates
    that recursive query; ``PostgresPartitionMixin`` owns the SQL text.

    Attributes:
        root_table: Root partitioned table name.
        schema: Optional schema; when omitted the search path resolves the
            root, exactly as ``to_regclass`` does.
        include_stats: Whether to read ``pg_class`` estimates and
            ``pg_total_relation_size`` for every node.
    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        root_table: str,
        schema: Optional[str] = None,
        *,
        include_stats: bool = True,
    ):
        super().__init__(dialect)
        if not root_table:
            raise ValueError("root_table must not be empty")
        self.root_table = root_table
        self.schema = schema
        self.include_stats = include_stats

    @property
    def qualified_name(self) -> str:
        """Return the ``to_regclass`` argument for the root table."""
        return "%s.%s" % (self.schema, self.root_table) if self.schema else self.root_table

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_partition_tree_query_statement"
