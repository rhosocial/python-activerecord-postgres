# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/address_standardizer.py
"""
PostgreSQL address_standardizer functionality mixin.

This module provides functionality to check address_standardizer extension features.

For SQL expression generation, use the function factories in
``functions/address_standardizer.py`` instead of the removed format_* methods.
"""


class PostgresAddressStandardizerMixin:
    """address_standardizer functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_address_standardizer_gate(self, expr: object) -> bool:
        """One check: address standardizer is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_address_standardizer():
            raise UnsupportedFeatureError(self.name, "address standardizer")
        return True

    def supports_address_standardizer(self) -> bool:
        """Check if address_standardizer extension is available."""
        return self.is_extension_installed("address_standardizer")
