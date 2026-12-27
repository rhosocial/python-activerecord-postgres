# src/rhosocial/activerecord/backend/impl/postgres/mixins/set_operation.py
"""PostgreSQL set operation feature support implementation."""


class PostgresSetOperationMixin:
    """PostgreSQL set operation override implementation.

    All features are native, using version number for detection.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_union(self) -> bool:
        return True

    def supports_union_all(self) -> bool:
        return True

    def supports_intersect(self) -> bool:
        return True

    def supports_except(self) -> bool:
        return True

    def supports_set_operation_order_by(self) -> bool:
        return True

    def supports_set_operation_limit_offset(self) -> bool:
        return True

    def supports_set_operation_for_update(self) -> bool:
        """Locking clauses are refused on a compound query.

        PostgreSQL 17 ``SELECT``: locking clauses "cannot be specified either
        for a ``UNION`` result or for any input of a ``UNION``" (the same
        wording applies to ``INTERSECT`` and ``EXCEPT``).
        """
        return False

    def supports_set_operation_parenthesized_arms(self) -> bool:
        """``(SELECT ... ORDER BY ...) UNION (SELECT ... LIMIT ...)`` is legal."""
        return True
