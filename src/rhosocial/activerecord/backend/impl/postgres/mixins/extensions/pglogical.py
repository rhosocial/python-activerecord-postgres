# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pglogical.py
"""PostgreSQL pglogical logical replication functionality mixin.

This module provides functionality to check pglogical extension features.

For SQL expression generation, use the function factories in
``functions/pglogical.py`` instead of the removed format_* methods.
"""


class PostgresPgLogicalMixin:
    """pglogical logical replication functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pglogical_gate(self, expr: object) -> bool:
        """One check: pglogical is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pglogical():
            raise UnsupportedFeatureError(self.name, "pglogical")
        return True

    def supports_pglogical(self) -> bool:
        """Check if pglogical extension is available."""
        return self.is_extension_installed("pglogical")

    def supports_pglogical_replication(self) -> bool:
        """Check if pglogical supports logical replication."""
        return self.check_extension_feature("pglogical", "replication")
