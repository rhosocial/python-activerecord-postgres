# src/rhosocial/activerecord/backend/impl/postgres/mixins/ilike.py
"""PostgreSQL ilike feature support implementation."""

from typing import Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.predicates import ILikePredicate


class PostgresILIKEMixin:
    """PostgreSQL ilike override implementation.

    All features are native, using version number for detection.

    This is the whole of the PostgreSQL side of ``ILIKE``: the node is the
    core one, whose ``format_method`` is ``format_ilike_predicate``, and the
    operator PostgreSQL emits is what the override below writes. A backend
    that redeclared the node would issue ``i_like_predicate`` twice, and an
    artifact could then no longer say which class it meant.
    """

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_ilike_gate(self, expr: object) -> bool:
        """One check: ilike is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_ilike():
            raise UnsupportedFeatureError(self.name, "ilike")
        return True

    def supports_ilike(self) -> bool:
        return True

    def format_ilike_predicate(self, expr: "ILikePredicate") -> Tuple[str, tuple]:
        """Format an ILIKE expression for PostgreSQL.

        Args:
            expr: The :class:`ILikePredicate` node to render. The node stores
                its own ``column``, ``pattern`` and ``negate`` data; the
                formatter takes no extra arguments so it can be dispatched
                uniformly as ``formatter(expr)``.

        Returns:
            Tuple of (SQL string, (pattern,) params tuple)

        """
        self.validate_ilike_gate(expr)

        col_sql, _ = expr.column.to_sql()

        placeholder = self.p()
        if expr.negate:
            sql = f"{col_sql} NOT ILIKE {placeholder}"
        else:
            sql = f"{col_sql} ILIKE {placeholder}"

        return sql, (expr.pattern,)
