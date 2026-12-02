# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/btree_gist.py
"""btree_gist capability probe.

Index DDL is produced by ``functions.btree_gist_index`` as an expression node.
"""


class PostgresBtreeGistMixin:
    """btree_gist composite index functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_btree_gist_gate(self, expr: object) -> bool:
        """One check: btree gist is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_btree_gist():
            raise UnsupportedFeatureError(self.name, "btree gist")
        return True

    def supports_btree_gist(self) -> bool:
        """Check if btree_gist extension is available."""
        return self.is_extension_installed("btree_gist")
