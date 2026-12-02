# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/timescaledb.py
"""Capability mixin for the TimescaleDB extension."""


class PostgreTimescaleDBMixin:
    """TimescaleDB hypertable capability."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_timescaledb_gate(self, expr: object) -> bool:
        """One check: timescaledb is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_timescaledb():
            raise UnsupportedFeatureError(self.name, "timescaledb")
        return True

    def supports_timescaledb(self) -> bool:
        """Whether TimescaleDB hypertable features are available."""
        return self.check_extension_feature("timescaledb", "hypertable")
