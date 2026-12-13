# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pg_surgery.py
"""
PostgreSQL pg_surgery data repair functionality mixin.

This module provides functionality to check pg_surgery extension features.

For SQL expression generation (e.g. heap_freeze, heap_page_header),
use the function factories in ``functions/pg_surgery.py``
instead of the removed format_* methods.
"""


class PostgresPgSurgeryMixin:
    """pg_surgery data repair functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pg_surgery_gate(self, expr: object) -> bool:
        """One check: pg surgery is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pg_surgery():
            raise UnsupportedFeatureError(self.name, "pg surgery")
        return True

    def supports_pg_surgery(self) -> bool:
        """Check if pg_surgery extension is available."""
        return self.is_extension_installed("pg_surgery")
