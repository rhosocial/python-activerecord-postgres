# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pgstattuple.py
"""Capability mixin for the pgstattuple extension."""

class PostgresPgstattupleMixin:
    """Tuple-level statistics."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pgstattuple_gate(self, expr: object) -> bool:
        """One check: pgstattuple is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pgstattuple():
            raise UnsupportedFeatureError(self.name, "pgstattuple")
        return True

    def supports_pgstattuple(self) -> bool:
        """Whether pgstattuple capabilities are available."""
        return self.check_extension_feature("pgstattuple", "tuple_stats")
