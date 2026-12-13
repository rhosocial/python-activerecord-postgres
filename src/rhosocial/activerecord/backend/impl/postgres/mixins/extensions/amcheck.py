# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/amcheck.py
"""Capability mixin for the amcheck extension."""

class PostgresAmcheckMixin:
    """Index and heap consistency checking."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_amcheck_gate(self, expr: object) -> bool:
        """One check: amcheck is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_amcheck():
            raise UnsupportedFeatureError(self.name, "amcheck")
        return True

    def supports_amcheck(self) -> bool:
        """Whether amcheck capabilities are available."""
        return self.check_extension_feature("amcheck", "integrity")
