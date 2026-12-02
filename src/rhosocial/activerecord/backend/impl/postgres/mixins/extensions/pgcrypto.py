# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pgcrypto.py
"""
PostgreSQL pgcrypto cryptographic functionality mixin.

This module provides functionality to check pgcrypto extension features.

For SQL expression generation, use the function factories in
``functions/pgcrypto.py`` instead of the removed format_* methods.
"""


class PostgresPgcryptoMixin:
    """pgcrypto cryptographic functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pgcrypto_gate(self, expr: object) -> bool:
        """One check: pgcrypto is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pgcrypto():
            raise UnsupportedFeatureError(self.name, "pgcrypto")
        return True

    def supports_pgcrypto(self) -> bool:
        """Check if pgcrypto extension is available."""
        return self.is_extension_installed("pgcrypto")
