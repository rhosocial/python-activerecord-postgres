# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/btree_gin.py
"""btree_gin capability probe.

Index DDL is produced by ``functions.btree_gin_index`` as an expression node.
"""


class PostgresBtreeGinMixin:
    """btree_gin composite index functionality implementation."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_btree_gin_gate(self, expr: object) -> bool:
        """One check: btree gin is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_btree_gin():
            raise UnsupportedFeatureError(self.name, "btree gin")
        return True

    def supports_btree_gin(self) -> bool:
        """Check if btree_gin extension is available."""
        return self.is_extension_installed("btree_gin")
