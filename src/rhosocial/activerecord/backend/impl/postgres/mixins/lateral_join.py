# src/rhosocial/activerecord/backend/impl/postgres/mixins/lateral_join.py
"""PostgreSQL lateral join feature support implementation."""


class PostgresLateralJoinMixin:
    """PostgreSQL lateral join override implementation.

    All features are native, using version number for detection.
    """

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_lateral_join_gate(self, expr: object) -> bool:
        """One check: lateral join is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_lateral_join():
            raise UnsupportedFeatureError(self.name, "lateral join")
        return True

    def supports_lateral_join(self) -> bool:
        return self.version_at_least((9, 3, 0))
