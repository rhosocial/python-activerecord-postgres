# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/subpartition_maintenance.py
"""PostgreSQL's subpartition maintenance capability switches.

PostgreSQL spells a nested partition as a child table that is itself
partitioned, so adding and dropping one use the same child-table statements as
``add``/``drop``. The remaining maintenance intents have no child-table
equivalent and stay default-negative.
"""

from __future__ import annotations

__all__ = ["PostgresSubpartitionMaintenanceMixin"]


class PostgresSubpartitionMaintenanceMixin:
    """Backend providers for the generic ``SubpartitionMaintenanceSupport`` group."""

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_add_subpartition(self) -> bool:
        """A nested partition is added as one more ``CREATE TABLE ... PARTITION OF``."""
        return self.supports_subpartitioning()

    def supports_drop_subpartition(self) -> bool:
        """A nested partition is dropped as the child table it is."""
        return self.supports_subpartitioning()

    def supports_split_subpartition(self) -> bool:
        return False

    def supports_merge_subpartition(self) -> bool:
        return False

    def supports_move_subpartition(self) -> bool:
        return False

    def supports_exchange_subpartition(self) -> bool:
        return False

    def supports_coalesce_subpartition(self) -> bool:
        return False
