# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pg_logicalinspect.py
"""Capability mixin for the pg_logicalinspect extension."""

class PostgresPgLogicalinspectMixin:
    """Logical decoding snapshot inspection."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pg_logicalinspect_gate(self, expr: object) -> bool:
        """One check: pg logicalinspect is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pg_logicalinspect():
            raise UnsupportedFeatureError(self.name, "pg logicalinspect")
        return True

    def supports_pg_logicalinspect(self) -> bool:
        """Whether pg_logicalinspect capabilities are available."""
        return self.check_extension_feature("pg_logicalinspect", "snapshot")
