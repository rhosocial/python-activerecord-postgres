# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pg_walinspect.py
"""
PostgreSQL pg_walinspect WAL inspection functionality mixin.

This module provides functionality to check pg_walinspect extension features.

For SQL expression generation (e.g. pg_get_wal_records_info,
pg_get_wal_blocks_info), use the function factories in
``functions/pg_walinspect.py`` instead of the removed format_* methods.

Note: pg_logical_emit_message is a built-in PostgreSQL function, not part
of the pg_walinspect extension. It has been removed from the pg_walinspect
function factory module.
"""


class PostgresPgWalinspectMixin:
    """pg_walinspect WAL inspection functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pg_walinspect_gate(self, expr: object) -> bool:
        """One check: pg walinspect is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pg_walinspect():
            raise UnsupportedFeatureError(self.name, "pg walinspect")
        return True

    def supports_pg_walinspect(self) -> bool:
        """Check if pg_walinspect extension is available."""
        return self.is_extension_installed("pg_walinspect")
