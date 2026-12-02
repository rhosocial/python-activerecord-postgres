# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/unaccent.py
"""PostgreSQL unaccent extension mixin.

``unaccent`` is a contrib module: it is available on every supported server,
but must be enabled per database with ``CREATE EXTENSION unaccent``.
"""


class PostgresUnaccentMixin:
    """unaccent text normalization capability."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_unaccent_gate(self, expr: object) -> bool:
        """One check: unaccent is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_unaccent():
            raise UnsupportedFeatureError(self.name, "unaccent")
        return True

    def supports_unaccent(self) -> bool:
        """Whether the ``unaccent()`` function is available."""
        return self.check_extension_feature("unaccent", "function")
