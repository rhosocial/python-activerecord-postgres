# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pageinspect.py
"""Capability mixin for the pageinspect extension."""

class PostgresPageinspectMixin:
    """Low-level inspection of database pages."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pageinspect_gate(self, expr: object) -> bool:
        """One check: pageinspect is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pageinspect():
            raise UnsupportedFeatureError(self.name, "pageinspect")
        return True

    def supports_pageinspect(self) -> bool:
        """Whether pageinspect capabilities are available."""
        return self.check_extension_feature("pageinspect", "page")
