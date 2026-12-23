# src/rhosocial/activerecord/backend/impl/postgres/mixins/returning.py
"""PostgreSQL returning feature support implementation."""


class PostgresReturningMixin:
    """PostgreSQL returning override implementation.

    All features are native, using version number for detection.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_returning_insert(self) -> bool:
        return self.version_at_least((8, 2, 0))

    def supports_returning_update(self) -> bool:
        return self.version_at_least((8, 2, 0))

    def supports_returning_delete(self) -> bool:
        return self.version_at_least((8, 2, 0))

    def supports_returning_old_new(self) -> bool:
        """PostgreSQL 17+ allows ``OLD.<col>`` / ``NEW.<col>`` in RETURNING."""
        return self.version_at_least((17, 0, 0))
