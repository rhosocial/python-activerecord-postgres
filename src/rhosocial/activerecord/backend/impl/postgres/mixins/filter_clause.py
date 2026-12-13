# src/rhosocial/activerecord/backend/impl/postgres/mixins/filter_clause.py
"""PostgreSQL filter clause feature support implementation."""


class PostgresFilterMixin:
    """PostgreSQL filter clause override implementation.

    All features are native, using version number for detection.
    """

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_filter_clause_gate(self, expr: object) -> bool:
        """One check: filter clause is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_filter_clause():
            raise UnsupportedFeatureError(self.name, "filter clause")
        return True

    def supports_filter_clause(self) -> bool:
        return self.version_at_least((9, 4, 0))
