# src/rhosocial/activerecord/backend/impl/postgres/mixins/ordered_set_aggregation.py
"""PostgreSQL ordered set aggregation feature support implementation."""


class PostgresOrderedSetAggMixin:
    """PostgreSQL ordered set aggregation override implementation.

    All features are native, using version number for detection.
    """

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_ordered_set_aggregation_gate(self, expr: object) -> bool:
        """One check: ordered set aggregation is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_ordered_set_aggregation():
            raise UnsupportedFeatureError(self.name, "ordered set aggregation")
        return True

    def supports_ordered_set_aggregation(self) -> bool:
        return self.version_at_least((9, 4, 0))
