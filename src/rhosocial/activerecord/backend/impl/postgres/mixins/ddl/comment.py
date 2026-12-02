# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/comment.py
"""PostgreSQL COMMENT ON DDL implementation."""

from enum import Enum
from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

if TYPE_CHECKING:
    from ...expression.statements.ddl.comment import PostgresCommentOnStatement


class PostgresCommentMixin:
    """PostgreSQL COMMENT ON implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "comment_on"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = "validate_comment_on"

    def supports_comment_on(self) -> bool:
        """Whether standalone ``COMMENT ON`` statements are supported.

        PostgreSQL has no inline ``COMMENT`` syntax; comments are annotated
        through the standalone ``COMMENT ON`` statement (available since
        7.2). Always ``True``.
        """
        return True

    # One-check validator mirroring core's CommentMixin: returns True or raises
    # the same UnsupportedFeatureError as core.

    def validate_comment_on(self, expr: "PostgresCommentOnStatement") -> bool:
        """One check: standalone ``COMMENT ON`` is supported. Returns True or raises."""
        if not self.supports_comment_on():
            raise UnsupportedFeatureError(self.name, "COMMENT ON")
        return True

    def format_comment_on_statement(self, expr: "PostgresCommentOnStatement") -> Tuple[str, tuple]:
        """Format COMMENT ON statement (PostgreSQL-specific).

        Accepts a :class:`~rhosocial.activerecord.backend.expression.objects.SchemaObject`
        holder carrying ``object_type``, the ``object`` being annotated,
        ``comment`` and an optional ``column``. The object renders itself, so a
        qualified name comes out of the namespace machinery rather than being
        assembled here; a ``column`` is appended after it when the target is a
        column of that object. The comment text is bound through a parameter
        placeholder (``IS ?`` / params); ``comment=None`` renders ``IS NULL``
        (clears the comment).

        Args:
            expr: ``CommentOnStatement`` carrying ``object_type``, ``object``,
                ``comment`` and an optional ``column``.

        Returns:
            Tuple of (SQL string, parameters)
        """
        self.validate_comment_on(expr)

        if expr.comment is None:
            comment_value = "NULL"
        else:
            comment_value = self.get_parameter_placeholder()

        object_sql, object_params = expr.object.to_sql()
        if expr.column:
            object_sql = f"{object_sql}.{self.format_identifier(expr.column)}"

        # ``object_type`` accepts the enum or its raw spelling.
        object_type = (
            expr.object_type.value if isinstance(expr.object_type, Enum) else expr.object_type
        )
        parts = ["COMMENT ON", object_type, object_sql]
        parts.append("IS")
        parts.append(comment_value)

        sql = " ".join(parts)

        if expr.comment is None:
            return sql, object_params
        return sql, tuple(object_params) + (expr.comment,)
