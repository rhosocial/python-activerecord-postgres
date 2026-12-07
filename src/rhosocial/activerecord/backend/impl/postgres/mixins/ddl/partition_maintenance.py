# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/partition_maintenance.py
"""PostgreSQL's parent-partition maintenance capability switches.

These are the backend-owned providers for the generic
``PartitionMaintenanceSupport`` group. Each member answers one operation with
a version probe or an always-False fact; there is no group-level master gate.
Suggestion methods read these switches -- they never consult a test-side list.
"""

from __future__ import annotations

__all__ = ["PostgresPartitionMaintenanceMixin"]


class PostgresPartitionMaintenanceMixin:
    """Maintenance switches PostgreSQL can actually answer for."""

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_add_partition(self) -> bool:
        """``CREATE TABLE ... PARTITION OF`` maps to declarative PG 10+."""
        return self.supports_table_partitioning()

    def supports_drop_partition(self) -> bool:
        """Drop the child table after detaching it, PG 10+."""
        return self.supports_table_partitioning()

    def supports_truncate_partition(self) -> bool:
        """``TRUNCATE TABLE`` on the child table, PG 10+."""
        return self.supports_table_partitioning()

    def supports_detach_partition(self) -> bool:
        """``ALTER TABLE ... DETACH PARTITION``, PG 10+."""
        return self.supports_table_partitioning()

    def supports_attach_partition(self) -> bool:
        """``ALTER TABLE ... ATTACH PARTITION``, PG 10+."""
        return self.supports_table_partitioning()

    def supports_detach_partition_concurrently(self) -> bool:
        """``DETACH PARTITION CONCURRENTLY`` arrived in PG 14."""
        return self.version_at_least((14, 0, 0))

    def supports_attach_partition_concurrently(self) -> bool:
        """This implementation never exposes concurrent ATTACH PARTITION."""
        return False

    def supports_reorganize_partition(self) -> bool:
        """MySQL-style REORGANIZE PARTITION does not exist in community PG."""
        return False

    def supports_split_partition(self) -> bool:
        """SPLIT PARTITION is Oracle syntax; community PG has no statement."""
        return False

    def supports_merge_partition(self) -> bool:
        """MERGE PARTITIONS is Oracle syntax; community PG has no statement."""
        return False

    def supports_exchange_partition(self) -> bool:
        """PostgreSQL has no EXCHANGE PARTITION statement."""
        return False

    def supports_exchange_partition_with_validation(self) -> bool:
        """No EXCHANGE PARTITION statement exists, with or without validation."""
        return False

    def supports_exchange_partition_without_validation(self) -> bool:
        """No EXCHANGE PARTITION statement exists, with or without validation."""
        return False

    def supports_coalesce_partition(self) -> bool:
        """HASH modulus is fixed at CREATE TABLE time; no COALESCE statement."""
        return False

    def supports_remove_partitioning(self) -> bool:
        """Removing partitioning in place requires a rebuild, not an ALTER."""
        return False

    def supports_move_partition(self) -> bool:
        """No MOVE PARTITION statement; SET TABLESPACE is not a partition DDL."""
        return False

    def supports_analyze_partition(self) -> bool:
        """ANALYZE covers the table, not one partition by name."""
        return False

    def supports_check_partition(self) -> bool:
        """No per-partition CHECK statement exists."""
        return False

    def supports_optimize_partition(self) -> bool:
        """VACUUM covers the table; there is no per-partition OPTIMIZE."""
        return False

    def supports_rebuild_partition(self) -> bool:
        """No REBUILD PARTITION statement; a rewrite is a new child table."""
        return False

    def supports_repair_partition(self) -> bool:
        """REPAIR is a MySQL concept; PostgreSQL has no such statement."""
        return False
