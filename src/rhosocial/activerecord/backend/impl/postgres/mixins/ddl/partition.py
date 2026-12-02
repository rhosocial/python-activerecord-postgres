# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/partition.py
"""PostgreSQL partitioning enhancements implementation.

This module provides the PostgresPartitionMixin class for handling
PostgreSQL table partitioning operations including RANGE, LIST, and HASH
partitioning with support for various PostgreSQL versions.
"""

from typing import Any, List, Optional, Tuple, TYPE_CHECKING  # noqa: F401

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.bases import BaseExpression
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import PartitionClause

if TYPE_CHECKING:
    from ...expression.statements.ddl import (
        PostgresPartitionValue,
        PostgresCreatePartitionStatement,
        PostgresDetachPartitionStatement,
        PostgresAttachPartitionStatement,
        PostgresPartitionMetadataQueryStatement,
        PostgresPartitionTreeQueryStatement,
    )


def _inline_partition_string(value: str) -> str:
    """Quote one partition-bound string atom for a DDL literal position.

    The caller has already decided that this string is a bound value rather
    than a parsed expression; doubling its quotes is escaping of that single
    declared atom, not a rewrite of an assembled SQL string.
    """
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


class PostgresPartitionMixin:
    """PostgreSQL partitioning enhancements implementation.

    All features are native, using version number for detection.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def _format_partition_table_ref(self, schema: Optional[str], table_name: str) -> str:
        """Render a partition or its parent table.

        Both sides of every partition statement -- CREATE ... PARTITION OF,
        ATTACH/DETACH PARTITION -- are ordinary tables living in a schema, so
        both go through the shared schema-object renderer and cannot drift
        apart from each other or from the rest of the dialect.
        """
        sql, _ = self.format_table_object(Table(self, table_name, schema_name=schema))
        return sql

    def supports_table_partitioning(self) -> bool:
        """Check if declarative table partitioning is supported.

        PostgreSQL 10+ supports declarative partitioning natively.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.version_at_least((10, 0, 0))

    def supports_partitioned_table_creation(self) -> bool:
        """Check if CREATE TABLE can create partitioned parent tables.

        Alias for supports_table_partitioning(), PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_partitioned_table_primary_key(self) -> bool:
        """Check if a partitioned parent table can declare a primary key.

        PostgreSQL 10 refused a PRIMARY KEY on a partitioned table unless
        it included the partition key, so a parent declared with one fails
        on 10 and works from 11 on -- a parent partitioned by created_at
        with PRIMARY KEY (id, created_at) is the shape callers rely on.

        Returns:
            True if PostgreSQL version >= 11.
        """
        return self.version_at_least((11, 0, 0))

    def supports_range_table_partitioning(self) -> bool:
        """Check if RANGE table partitioning is supported.

        Native feature, PostgreSQL 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_list_table_partitioning(self) -> bool:
        """Check if LIST table partitioning is supported.

        Native feature, PostgreSQL 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_hash_table_partitioning(self) -> bool:
        """Check if HASH table partitioning is supported.

        Native feature, PostgreSQL 11+.

        Returns:
            True if PostgreSQL version >= 11.
        """
        return self.version_at_least((11, 0, 0))

    def supports_subpartitioning(self) -> bool:
        """Check if nested partitioning is supported.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_partition_metadata_introspection(self) -> bool:
        """Check if partition metadata introspection is available.

        Uses pg_catalog views to introspect partition structure, PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_add_partition(self) -> bool:
        """Check if adding a partition is supported.

        Maps to CREATE TABLE ... PARTITION OF, PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_drop_partition(self) -> bool:
        """Check if dropping a partition is supported.

        Maps to DROP TABLE on the child partition table, PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_truncate_partition(self) -> bool:
        """Check if truncating a partition is supported.

        Maps to TRUNCATE TABLE on the child partition table, PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_reorganize_partition(self) -> bool:
        """Check if MySQL-style REORGANIZE PARTITION is supported.

        Community PostgreSQL has no ``REORGANIZE PARTITION`` statement, and it
        has no ``MERGE PARTITIONS`` / ``SPLIT PARTITION`` statement either --
        those are Oracle Database commands (carried by Oracle-compatible forks
        such as EDB Postgres Advanced Server), not community PostgreSQL. A
        partition is reshaped by detaching it, creating the replacement
        partitions, and attaching them; retiring one is DETACH + DROP.

        Returns:
            Always False.
        """
        return False

    def supports_merge_partition(self) -> bool:
        """Check if ``ALTER TABLE ... MERGE PARTITIONS`` is supported.

        Community PostgreSQL has no such statement on any version: the
        ``ALTER TABLE`` reference lists only ATTACH PARTITION and DETACH
        PARTITION for partition maintenance. ``MERGE PARTITIONS`` is Oracle
        Database syntax (also carried by Oracle-compatible forks such as EDB
        Postgres Advanced Server), so the answer is always False rather than a
        version question.

        Returns:
            Always False.
        """
        return False

    def supports_split_partition(self) -> bool:
        """Check if ``ALTER TABLE ... SPLIT PARTITION`` is supported.

        Community PostgreSQL has no such statement on any version: the
        ``ALTER TABLE`` reference lists only ATTACH PARTITION and DETACH
        PARTITION for partition maintenance. ``SPLIT PARTITION`` is Oracle
        Database syntax (also carried by Oracle-compatible forks such as EDB
        Postgres Advanced Server), so the answer is always False rather than a
        version question.

        Returns:
            Always False.
        """
        return False

    def supports_attach_partition(self) -> bool:
        """Check if ATTACH PARTITION is supported.

        PostgreSQL supports ALTER TABLE ... ATTACH PARTITION, PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def supports_detach_partition(self) -> bool:
        """Check if DETACH PARTITION is supported.

        PostgreSQL supports ALTER TABLE ... DETACH PARTITION, PG 10+.

        Returns:
            True if PostgreSQL version >= 10.
        """
        return self.supports_table_partitioning()

    def format_partition_clause(self, expr) -> Tuple[str, tuple]:
        """Format a PostgreSQL PARTITION BY clause from PartitionClause."""
        if not self.supports_partitioned_table_creation():
            raise UnsupportedFeatureError(
                self.name,
                "declarative table partitioning",
                "Declarative table partitioning requires PostgreSQL 10+.",
            )

        if expr.dialect is not self:
            raise ValueError("partition clause must use the PostgreSQL dialect")
        method = expr.method.upper()
        if method == "RANGE":
            if not self.supports_range_table_partitioning():
                raise UnsupportedFeatureError(self.name, "RANGE partitioning")
        elif method == "LIST":
            if not self.supports_list_table_partitioning():
                raise UnsupportedFeatureError(self.name, "LIST partitioning")
        elif method == "HASH":
            if not self.supports_hash_table_partitioning():
                raise UnsupportedFeatureError(
                    self.name,
                    "HASH partitioning",
                    "HASH partitioning requires PostgreSQL 11+.",
                )
        elif method in {"KEY", "RANGE COLUMNS", "LIST COLUMNS", "LINEAR HASH", "LINEAR KEY"}:
            raise UnsupportedFeatureError(
                self.name,
                f"{method} partitioning",
                "This is not a PostgreSQL partitioning method.",
            )
        else:
            raise ValueError(f"Invalid PostgreSQL partition method: {expr.method}")
        if method == "LIST" and len(expr.keys) != 1:
            raise ValueError("PostgreSQL LIST partitioning accepts exactly one key expression")

        key_parts: List[str] = []
        params: List[Any] = []
        for key in expr.keys:
            if key.dialect is not self:
                raise ValueError("partition key expressions must use the PostgreSQL dialect")
            key_sql, key_params = key.to_sql()
            if key_params:
                raise ValueError("partition key expressions must not contain bind parameters")
            key_parts.append(key_sql)
        return f" PARTITION BY {method} ({', '.join(key_parts)})", tuple(params)

    def supports_default_partition(self) -> bool:
        """Check if DEFAULT partition is supported.

        Native feature, PostgreSQL 11+. Allows a DEFAULT partition to catch
        rows that do not match any other partition.

        Returns:
            True if PostgreSQL version >= 11.
        """
        return self.version_at_least((11, 0, 0))

    def supports_partition_key_update(self) -> bool:
        """Check if partition key update row movement is supported.

        Native feature, PostgreSQL 11+. When a partition key is updated,
        rows automatically move to the correct partition.

        Returns:
            True if PostgreSQL version >= 11.
        """
        return self.version_at_least((11, 0, 0))

    def supports_concurrent_detach(self) -> bool:
        """Check if CONCURRENTLY DETACH is supported.

        Native feature, PostgreSQL 14+. Enables non-blocking partition
        detachment without exclusive locks.

        Returns:
            True if PostgreSQL version >= 14.
        """
        return self.version_at_least((14, 0, 0))

    def supports_concurrent_attach(self) -> bool:
        """Check if CONCURRENTLY ATTACH is exposed by this implementation.

        Returns:
            Always False.
        """
        return False

    def supports_partition_bounds_expression(self) -> bool:
        """Check if partition bounds expressions are supported.

        Native feature, PostgreSQL 12+. Enables non-constant expressions
        in partition bound specifications.

        Returns:
            True if PostgreSQL version >= 12.
        """
        return self.version_at_least((12, 0, 0))

    def supports_partitionwise_join(self) -> bool:
        """Check if partitionwise join optimization is supported.

        Native feature, PostgreSQL 11+. Enables join optimization for
        partitioned tables.

        Returns:
            True if PostgreSQL version >= 11.
        """
        return self.version_at_least((11, 0, 0))

    def supports_partitionwise_aggregate(self) -> bool:
        """Check if partitionwise aggregate optimization is supported.

        Native feature, PostgreSQL 11+. Enables aggregate optimization for
        partitioned tables.

        Returns:
            True if PostgreSQL version >= 11.
        """
        return self.version_at_least((11, 0, 0))

    def format_partition_value(self, expr: "PostgresPartitionValue") -> Tuple[str, tuple]:
        """Format a PostgreSQL partition bound value."""
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "partition boundary value",
                "Declarative table partitioning requires PostgreSQL 10+.",
            )

        from datetime import date, datetime
        from decimal import Decimal
        from math import isfinite

        value = expr.value
        if isinstance(value, BaseExpression):
            if not self.supports_partition_bounds_expression():
                raise UnsupportedFeatureError(
                    self.name,
                    "partition bound expressions",
                    "Partition bound expressions require PostgreSQL 12+.",
                )
            # The tree renders as the caller composed it; a literal inside a
            # DDL position is the caller's to mark ``inline=True``, and one
            # that still binds is refused by name here.
            value_sql, value_params = value.to_sql()
            if value_params:
                raise ValueError("partition bound expressions must not contain bind parameters")
            return value_sql, ()
        if value is None:
            return "NULL", ()
        if isinstance(value, bool):
            raise TypeError("partition value must not be bool")
        if isinstance(value, str):
            upper_value = value.upper()
            if expr.partition_type in {None, "RANGE"} and upper_value in {
                "MINVALUE",
                "MAXVALUE",
            }:
                return upper_value, ()
            if expr.partition_type is None and upper_value == "DEFAULT":
                if not self.supports_default_partition():
                    raise UnsupportedFeatureError(
                        self.name,
                        "DEFAULT partition boundary",
                        "DEFAULT partitions require PostgreSQL 11+.",
                    )
                return "DEFAULT", ()
            return _inline_partition_string(value), ()
        if isinstance(value, int):
            return str(value), ()
        if isinstance(value, float):
            if not isfinite(value):
                raise ValueError("partition value float must be finite")
            return repr(value), ()
        if isinstance(value, Decimal):
            if not value.is_finite():
                raise ValueError("partition value Decimal must be finite")
            return str(value), ()
        if isinstance(value, datetime):
            return f"'{value.isoformat(sep=' ')}'", ()
        if isinstance(value, date):
            return f"'{value.isoformat()}'", ()
        raise TypeError(
            "partition value must be a supported expression, str, int, float, "
            f"Decimal, date, datetime, or None, got {type(value).__name__}"
        )

    def _format_list_partition_values(self, values: Any) -> Tuple[List[str], List[Any]]:
        if not isinstance(values, (list, tuple)) or not values:
            raise ValueError("LIST partition requires a non-empty 'values' list")
        if any(isinstance(value, (list, tuple)) for value in values):
            raise ValueError(
                "PostgreSQL LIST partitioning accepts exactly one bound expression per value; "
                "nested rows are not supported"
            )

        from ...expression.statements.ddl import PostgresPartitionValue

        value_sql_parts = []
        params: List[Any] = []
        for value in values:
            value_sql, value_params = PostgresPartitionValue(
                self,
                value,
                partition_type="LIST",
            ).to_sql()
            value_sql_parts.append(value_sql)
            params.extend(value_params)
        return value_sql_parts, params

    def format_create_partition_statement(
        self,
        expr: "PostgresCreatePartitionStatement",
    ) -> Tuple[str, tuple]:
        """Format CREATE TABLE ... PARTITION OF for PostgreSQL."""
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TABLE ... PARTITION OF",
                "Declarative table partitioning requires PostgreSQL 10+.",
            )
        if not isinstance(expr.partition_type, str):
            raise TypeError("partition_type must be a string")
        partition_type = expr.partition_type.upper()
        if partition_type not in {"RANGE", "LIST", "HASH"}:
            raise ValueError(f"Invalid partition_type: {partition_type}")

        default_marker = expr.partition_values.get("default", False)
        if not isinstance(default_marker, bool):
            raise TypeError("partition_values['default'] must be a bool")
        if default_marker:
            if partition_type == "HASH":
                raise ValueError("HASH partitions cannot use DEFAULT")
            if not self.supports_default_partition():
                raise UnsupportedFeatureError(
                    self.name,
                    "DEFAULT partition",
                    "DEFAULT partitions require PostgreSQL 11+.",
                )

        parts = ["CREATE TABLE"]
        if expr.if_not_exists:
            parts.append("IF NOT EXISTS")
        child_name = self._format_partition_table_ref(expr.schema, expr.partition_name)
        parts.append(child_name)

        parent_schema = expr.parent_schema if expr.parent_schema is not None else expr.schema
        parent_name = self._format_partition_table_ref(parent_schema, expr.parent_table)
        parts.append(f"PARTITION OF {parent_name}")

        params: List[Any] = []
        from ...expression.statements.ddl import PostgresPartitionValue

        if default_marker:
            parts.append("DEFAULT")
        elif partition_type == "RANGE":
            from_value = expr.partition_values.get("from")
            to_value = expr.partition_values.get("to")
            if from_value is None or to_value is None:
                raise ValueError("RANGE partition requires 'from' and 'to' values")
            from_values = (
                list(from_value) if isinstance(from_value, (list, tuple)) else [from_value]
            )
            to_values = list(to_value) if isinstance(to_value, (list, tuple)) else [to_value]
            if not from_values or not to_values:
                raise ValueError("RANGE partition boundaries must not be empty")
            if len(from_values) != len(to_values):
                raise ValueError("RANGE partition boundaries must have the same column count")
            from_sql_parts = []
            to_sql_parts = []
            for value in from_values:
                value_sql, value_params = PostgresPartitionValue(
                    self,
                    value,
                    partition_type="RANGE",
                ).to_sql()
                from_sql_parts.append(value_sql)
                params.extend(value_params)
            for value in to_values:
                value_sql, value_params = PostgresPartitionValue(
                    self,
                    value,
                    partition_type="RANGE",
                ).to_sql()
                to_sql_parts.append(value_sql)
                params.extend(value_params)
            parts.append(
                f"FOR VALUES FROM ({', '.join(from_sql_parts)}) " f"TO ({', '.join(to_sql_parts)})"
            )
        elif partition_type == "LIST":
            value_sql_parts, value_params = self._format_list_partition_values(
                expr.partition_values.get("values")
            )
            params.extend(value_params)
            parts.append(f"FOR VALUES IN ({', '.join(value_sql_parts)})")
        else:
            if not self.supports_hash_table_partitioning():
                raise UnsupportedFeatureError(
                    self.name,
                    "HASH partitioning",
                    "HASH partitioning requires PostgreSQL 11+.",
                )
            modulus = expr.partition_values.get("modulus")
            remainder = expr.partition_values.get("remainder")
            if modulus is None or remainder is None:
                raise ValueError("HASH partition requires 'modulus' and 'remainder'")
            if isinstance(modulus, bool) or not isinstance(modulus, int):
                raise TypeError("HASH modulus must be an int")
            if modulus <= 0:
                raise ValueError("HASH modulus must be a positive integer")
            if isinstance(remainder, bool) or not isinstance(remainder, int):
                raise TypeError("HASH remainder must be an int")
            if not 0 <= remainder < modulus:
                raise ValueError("HASH remainder must satisfy 0 <= remainder < modulus")
            parts.append(f"FOR VALUES WITH (MODULUS {modulus}, REMAINDER {remainder})")

        if expr.partition_clause is not None:
            if not isinstance(expr.partition_clause, PartitionClause):
                raise TypeError("partition_clause must be a PartitionClause")
            clause_sql, clause_params = expr.partition_clause.to_sql()
            if clause_params:
                raise ValueError("partition clause must not contain bind parameters")
            parts.append(clause_sql.strip())
        if expr.tablespace:
            parts.append(f"TABLESPACE {self.format_identifier(expr.tablespace)}")

        return " ".join(parts), tuple(params)

    def format_detach_partition_statement(
        self,
        expr: "PostgresDetachPartitionStatement",
    ) -> Tuple[str, tuple]:
        """Format ALTER TABLE ... DETACH PARTITION statement from expression.

        - ``expr.parent_table`` — partitioned table name.
        - ``expr.schema`` — optional schema qualifier.
        - ``expr.partition_name`` — partition to detach.
        - ``expr.concurrently`` — add ``DETACH CONCURRENTLY`` (PG 14+).
        - ``expr.finalize`` — add ``FINALIZE`` (valid only with CONCURRENTLY).

        Args:
            expr: PostgresDetachPartitionStatement instance

        Returns:
            Tuple of (SQL string, empty params tuple)

        """
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE ... DETACH PARTITION",
                "Declarative table partitioning requires PostgreSQL 10+.",
            )

        parts = ["ALTER TABLE"]

        parent_schema = expr.parent_schema if expr.parent_schema is not None else expr.schema
        parts.append(self._format_partition_table_ref(parent_schema, expr.parent_table))

        if expr.concurrently and not self.supports_concurrent_detach():
            raise ValueError("DETACH CONCURRENTLY requires PostgreSQL 14+")
        parts.append("DETACH PARTITION")

        parts.append(self._format_partition_table_ref(expr.schema, expr.partition_name))

        if expr.concurrently:
            parts.append("CONCURRENTLY")

        if expr.finalize:
            if not expr.concurrently:
                raise ValueError("FINALIZE only valid with CONCURRENTLY")
            parts.append("FINALIZE")

        return (" ".join(parts), ())

    def format_attach_partition_statement(
        self,
        expr: "PostgresAttachPartitionStatement",
    ) -> Tuple[str, tuple]:
        """Format ALTER TABLE ... ATTACH PARTITION for PostgreSQL."""
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE ... ATTACH PARTITION",
                "Declarative table partitioning requires PostgreSQL 10+.",
            )
        if expr.concurrently:
            raise UnsupportedFeatureError(
                self.name,
                "ATTACH PARTITION CONCURRENTLY",
                "Use non-concurrent ATTACH PARTITION.",
            )
        if not isinstance(expr.partition_type, str):
            raise TypeError("partition_type must be a string")
        partition_type = expr.partition_type.upper()
        if partition_type not in {"RANGE", "LIST", "HASH"}:
            raise ValueError(f"Invalid partition_type: {partition_type}")

        default_marker = expr.partition_values.get("default", False)
        if not isinstance(default_marker, bool):
            raise TypeError("partition_values['default'] must be a bool")
        if default_marker:
            if partition_type == "HASH":
                raise ValueError("HASH partitions cannot use DEFAULT")
            if not self.supports_default_partition():
                raise UnsupportedFeatureError(
                    self.name,
                    "DEFAULT partition",
                    "DEFAULT partitions require PostgreSQL 11+.",
                )

        parts = ["ALTER TABLE"]
        parent_schema = expr.parent_schema if expr.parent_schema is not None else expr.schema
        parent_name = self._format_partition_table_ref(parent_schema, expr.parent_table)
        partition_name = self._format_partition_table_ref(expr.schema, expr.partition_name)
        parts.extend((parent_name, "ATTACH PARTITION", partition_name))

        params: List[Any] = []
        from ...expression.statements.ddl import PostgresPartitionValue

        if default_marker:
            parts.append("DEFAULT")
        elif partition_type == "RANGE":
            from_value = expr.partition_values.get("from")
            to_value = expr.partition_values.get("to")
            if from_value is None or to_value is None:
                raise ValueError("RANGE partition requires 'from' and 'to' values")
            from_values = (
                list(from_value) if isinstance(from_value, (list, tuple)) else [from_value]
            )
            to_values = list(to_value) if isinstance(to_value, (list, tuple)) else [to_value]
            if not from_values or not to_values:
                raise ValueError("RANGE partition boundaries must not be empty")
            if len(from_values) != len(to_values):
                raise ValueError("RANGE partition boundaries must have the same column count")
            from_sql_parts = []
            to_sql_parts = []
            for value in from_values:
                value_sql, value_params = PostgresPartitionValue(
                    self,
                    value,
                    partition_type="RANGE",
                ).to_sql()
                from_sql_parts.append(value_sql)
                params.extend(value_params)
            for value in to_values:
                value_sql, value_params = PostgresPartitionValue(
                    self,
                    value,
                    partition_type="RANGE",
                ).to_sql()
                to_sql_parts.append(value_sql)
                params.extend(value_params)
            parts.append(
                f"FOR VALUES FROM ({', '.join(from_sql_parts)}) " f"TO ({', '.join(to_sql_parts)})"
            )
        elif partition_type == "LIST":
            value_sql_parts, value_params = self._format_list_partition_values(
                expr.partition_values.get("values")
            )
            params.extend(value_params)
            parts.append(f"FOR VALUES IN ({', '.join(value_sql_parts)})")
        else:
            if not self.supports_hash_table_partitioning():
                raise UnsupportedFeatureError(
                    self.name,
                    "HASH partitioning",
                    "HASH partitioning requires PostgreSQL 11+.",
                )
            modulus = expr.partition_values.get("modulus")
            remainder = expr.partition_values.get("remainder")
            if modulus is None or remainder is None:
                raise ValueError("HASH partition requires 'modulus' and 'remainder'")
            if isinstance(modulus, bool) or not isinstance(modulus, int):
                raise TypeError("HASH modulus must be an int")
            if modulus <= 0:
                raise ValueError("HASH modulus must be a positive integer")
            if isinstance(remainder, bool) or not isinstance(remainder, int):
                raise TypeError("HASH remainder must be an int")
            if not 0 <= remainder < modulus:
                raise ValueError("HASH remainder must satisfy 0 <= remainder < modulus")
            parts.append(f"FOR VALUES WITH (MODULUS {modulus}, REMAINDER {remainder})")

        return " ".join(parts), tuple(params)

    def format_partition_tree_query_statement(
        self, expr: "PostgresPartitionTreeQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format the recursive pg_catalog query for a partition subtree.

        The query starts at the root table named by ``expr.qualified_name``
        (resolved with ``to_regclass`` so schema-less callers follow the search
        path) and walks ``pg_inherits`` to every descendant. Each row carries
        the server's own bound text, the child strategy, the tree level and,
        optionally, relation-size estimates.

        Args:
            expr: PostgresPartitionTreeQueryStatement instance.

        Returns:
            Tuple of (SQL string with one ``%s`` placeholder, params tuple).
        """
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "partition tree introspection",
                "Partition tree introspection requires PostgreSQL 10+.",
            )
        if expr.include_stats:
            stats_columns = """
                       CASE WHEN cls.reltuples < 0 THEN NULL
                            ELSE cls.reltuples::bigint END AS row_count,
                       pg_total_relation_size(tree.oid) AS total_bytes,"""
        else:
            stats_columns = """
                       NULL::bigint AS row_count,
                       NULL::bigint AS total_bytes,"""
        sql = f"""
            WITH RECURSIVE partition_tree AS (
                SELECT cls.oid, cls.relname AS name, 0 AS level,
                       NULL::oid AS parent_oid
                FROM pg_class cls
                WHERE cls.oid = to_regclass({self.p()})
                UNION ALL
                SELECT child.oid, child.relname, tree.level + 1, tree.oid
                FROM partition_tree tree
                JOIN pg_inherits inh ON inh.inhparent = tree.oid
                JOIN pg_class child ON child.oid = inh.inhrelid
            )
            SELECT tree.name AS name,
                   tree.level AS level,
                   parent.relname AS parent,
                   ns.nspname AS schema_name,
                   pg_get_partkeydef(tree.oid) AS partition_key,
                   pg_get_expr(cls.relpartbound, cls.oid) AS bound,{stats_columns}
                   cls.relkind = 'p' AS is_partitioned
            FROM partition_tree tree
            JOIN pg_class cls ON cls.oid = tree.oid
            JOIN pg_namespace ns ON ns.oid = cls.relnamespace
            LEFT JOIN pg_class parent ON parent.oid = tree.parent_oid
            ORDER BY tree.level, tree.name
        """
        return sql, (expr.qualified_name,)

    def format_partition_metadata_query_statement(
        self, expr: "PostgresPartitionMetadataQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format pg_catalog query for partition metadata introspection.

        Builds a parameterised query against pg_catalog to inspect a partitioned
        table's partition key, child partitions, and their bounds.

        - ``expr.parent_table`` — name of the parent partitioned table.
        - ``expr.schema`` — optional schema to scope the query (None = all schemas).
        - ``expr.include_partitions`` — if True, lists child partitions with bounds;
          if False, returns only parent metadata without partition details.

        The query uses parameter binding (%s placeholders) with
        (parent_table, schema, schema) as parameters. When schema is None,
        the WHERE clause omits the namespace filter.

        Args:
            expr: PostgresPartitionMetadataQueryStatement with parent table details.

        Returns:
            Tuple of (SQL string with %s placeholders, params tuple).

        Raises:
            UnsupportedFeatureError: If PostgreSQL version < 10.
        """
        if not self.supports_table_partitioning():
            raise UnsupportedFeatureError(
                self.name,
                "partition metadata introspection",
                "Partition metadata introspection requires PostgreSQL 10+.",
            )

        params: List[Any] = [expr.parent_table]
        schema_filter = ""
        if expr.schema is not None:
            schema_filter = f" AND parent_ns.nspname = {self.p()}"
            params.append(expr.schema)

        if expr.include_partitions:
            sql = f"""
                SELECT pg_get_partkeydef(parent.oid) AS partition_key,
                       child.relname AS name,
                       pg_get_expr(child.relpartbound, child.oid) AS bound
                FROM pg_class parent
                JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
                LEFT JOIN pg_partitioned_table partitioned_parent
                  ON partitioned_parent.partrelid = parent.oid
                LEFT JOIN pg_inherits i ON i.inhparent = parent.oid
                LEFT JOIN pg_class child ON child.oid = i.inhrelid
                WHERE parent.relname = {self.p()}{schema_filter}
                  AND (
                      parent.relkind = 'p'
                      OR partitioned_parent.partrelid IS NOT NULL
                  )
                ORDER BY child.relname
            """
        else:
            sql = f"""
                SELECT pg_get_partkeydef(parent.oid) AS partition_key,
                       NULL::text AS name,
                       NULL::text AS bound
                FROM pg_class parent
                JOIN pg_namespace parent_ns ON parent_ns.oid = parent.relnamespace
                LEFT JOIN pg_partitioned_table partitioned_parent
                  ON partitioned_parent.partrelid = parent.oid
                WHERE parent.relname = {self.p()}{schema_filter}
                  AND (
                      parent.relkind = 'p'
                      OR partitioned_parent.partrelid IS NOT NULL
                  )
            """
        return sql, tuple(params)
