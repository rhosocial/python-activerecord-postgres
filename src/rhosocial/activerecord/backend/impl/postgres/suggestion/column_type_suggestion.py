# src/rhosocial/activerecord/backend/impl/postgres/suggestion/column_type_suggestion.py
"""PostgreSQL's column-class answers, as a suggestion mixin.

The tables themselves live in :mod:`..mixins.column_type`; this module holds
only the two protocol methods that report them. Each call builds a fresh
``dict`` so the frozen suggestion dataclass never shares a mutable table with
the caller or a later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeSuggestion,
    ExtraColumnTypeSuggestion,
)


class PostgresColumnTypeSuggestionMixin:
    """Report the Python-type -> column-class tables PostgreSQL owns."""

    def suggest_column_types(self) -> ColumnTypeSuggestion:
        from ..mixins.column_type import POSTGRES_COLUMN_TYPES

        return ColumnTypeSuggestion(table=dict(POSTGRES_COLUMN_TYPES))

    def suggest_extra_column_types(self) -> ExtraColumnTypeSuggestion:
        """This server's own value classes -> their column classes.

        A field annotated with a PostgreSQL value class (``Point``,
        ``PostgresXML``, ``PostgresMoney``) resolves without a declaration.
        The range wrappers are absent on purpose -- see
        :data:`POSTGRES_EXTRA_COLUMN_TYPES`.
        """
        from ..mixins.column_type import POSTGRES_EXTRA_COLUMN_TYPES

        return ExtraColumnTypeSuggestion(table=dict(POSTGRES_EXTRA_COLUMN_TYPES))


__all__ = ["PostgresColumnTypeSuggestionMixin"]
