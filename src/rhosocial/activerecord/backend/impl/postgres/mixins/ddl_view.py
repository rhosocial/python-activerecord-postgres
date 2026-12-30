# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl_view.py
"""PostgreSQL view feature support implementation."""

from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import View

if TYPE_CHECKING:
    from ....expression.statements.ddl_view import CreateViewStatement


class PostgresViewMixin:
    """PostgreSQL view feature support implementation."""

    #: This module aggregates independent members; it answers no single question.
    __capability_kind__ = "container"

    def supports_or_replace_view(self) -> bool:
        return True

    def supports_create_or_replace_view(self) -> bool:
        return True

    def supports_if_not_exists_view(self) -> bool:
        """PostgreSQL has no ``CREATE VIEW IF NOT EXISTS`` clause.

        The synopsis is ``CREATE [ OR REPLACE ] [ TEMP | TEMPORARY ]
        [ RECURSIVE ] VIEW ...``. ``OR REPLACE`` is the available way to
        tolerate an existing view, and it is a different statement form.
        """
        return False

    def supports_temporary_view(self) -> bool:
        return True

    def supports_create_view_bind_parameters(self) -> bool:
        """PostgreSQL refuses bind parameters in a view body.

        Measured on 19beta4: a view whose definition binds is rejected with
        "there is no parameter $1". The definition is stored and run again
        later, where a bound value has no meaning.
        """
        return False

    def supports_if_exists_view(self) -> bool:
        """``DROP VIEW IF EXISTS`` is supported on every supported version.

        The synopsis is ``DROP VIEW [ IF EXISTS ] name [, ...]
        [ CASCADE | RESTRICT ]`` in the PostgreSQL 9.6 documentation (this
        backend's baseline) and in the current documentation. The
        ``DropViewMixin`` formatter formats the clause through this probe.
        """
        return True

    def supports_view_check_option(self) -> bool:
        return True

    def supports_cascade_view(self) -> bool:
        return True

    def supports_restrict_view(self) -> bool:
        """``DROP VIEW ... RESTRICT`` is in the synopsis.

        PostgreSQL accepts ``DROP VIEW name [ CASCADE | RESTRICT ]`` (measured
        on PostgreSQL 16); RESTRICT is the default behavior but the token
        itself is legal.
        """
        return True

    def format_create_view_statement(self, expr: "CreateViewStatement") -> Tuple[str, tuple]:
        """Format CREATE VIEW statement for PostgreSQL.

        - ``expr.temporary`` — add ``TEMPORARY``.
        - ``expr.replace`` — add ``OR REPLACE``.
        - ``expr.if_not_exists`` — refused: PostgreSQL has no such clause.
        - ``expr.view`` — the view being created, which formats its own name.
        - ``expr.column_aliases`` — optional list of column aliases.
        - ``expr.query`` — source SELECT expression.
        - ``expr.options.check_option`` — ``WITH {LOCAL|CASCADED} CHECK OPTION``.

        Args:
            expr: CreateViewStatement instance

        Returns:
            Tuple of (SQL string, params tuple)

        Raises:
            TypeError: ``expr.view`` is not a :class:`~...expression.objects.View`.
                Another object kind would have had its own name formatted as the
                view's, because ``to_sql`` dispatches on the object's own
                ``format_method``.
            UnsupportedFeatureError: ``expr.if_not_exists`` is set. PostgreSQL
                has no ``CREATE VIEW IF NOT EXISTS`` clause, so the qualifier
                is refused by name rather than silently dropped.
        """
        if not isinstance(expr.view, View):
            raise TypeError(
                f"CreateViewStatement.view must be a View, "
                f"got {type(expr.view).__name__}"
            )
        if expr.if_not_exists:
            raise UnsupportedFeatureError(
                self.name,
                "CREATE VIEW IF NOT EXISTS",
                f"{self.name} has no CREATE VIEW IF NOT EXISTS clause; "
                f"CREATE OR REPLACE VIEW is the available alternative.",
            )
        parts = ["CREATE"]

        if expr.temporary:
            parts.append("TEMPORARY")

        if expr.replace and self.supports_create_or_replace_view():
            parts.append("OR REPLACE")

        parts.append("VIEW")
        parts.append(expr.view.to_sql()[0])

        if expr.column_aliases:
            cols = ", ".join(self.format_identifier(c) for c in expr.column_aliases)
            parts.append(f"({cols})")

        query_sql, query_params = expr.query.to_sql()
        if query_params and not self.supports_create_view_bind_parameters():
            self.refuse_ddl_bind_parameters("CREATE VIEW with bound parameters")
        parts.append(f"AS {query_sql}")

        if expr.options and expr.options.check_option:
            check_option = expr.options.check_option.value
            parts.append(f"WITH {check_option} CHECK OPTION")

        return " ".join(parts), query_params
