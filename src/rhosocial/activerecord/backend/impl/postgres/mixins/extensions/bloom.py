# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/bloom.py
"""bloom capability probe. Index DDL comes from ``functions.bloom.bloom_index``."""


class PostgresBloomMixin:
    """bloom filter index functionality implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "bloom_index"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_bloom_index_gate(self, expr: object) -> bool:
        """One check: bloom index is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_bloom_index():
            raise UnsupportedFeatureError(self.name, "bloom index")
        return True

    def supports_bloom_index(self) -> bool:
        """Check if bloom index is supported."""
        return self.check_extension_feature("bloom", "index")

    def render_bloom_access_method(self) -> str:
        """Render the bloom access-method setting (a string utility)."""
        return "SET default_index_access_method = 'bloom'"
