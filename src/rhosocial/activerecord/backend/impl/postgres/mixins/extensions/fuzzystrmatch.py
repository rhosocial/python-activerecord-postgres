# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/fuzzystrmatch.py
"""
PostgreSQL fuzzystrmatch fuzzy string matching functionality mixin.

This module provides functionality to check fuzzystrmatch extension features.

For SQL expression generation, use the function factories in
``functions/fuzzystrmatch.py`` instead of the removed format_* methods.
"""


class PostgresFuzzystrmatchMixin:
    """fuzzystrmatch fuzzy string matching functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_fuzzystrmatch_gate(self, expr: object) -> bool:
        """One check: fuzzystrmatch is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_fuzzystrmatch():
            raise UnsupportedFeatureError(self.name, "fuzzystrmatch")
        return True

    def supports_fuzzystrmatch(self) -> bool:
        """Check if fuzzystrmatch extension is available."""
        return self.is_extension_installed("fuzzystrmatch")
