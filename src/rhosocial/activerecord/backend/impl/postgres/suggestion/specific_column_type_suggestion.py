# src/rhosocial/activerecord/backend/impl/postgres/suggestion/specific_column_type_suggestion.py
"""PostgreSQL's extra column-class answers, as a suggestion mixin.

The table lives in :mod:`..mixins.column_type`; this module holds only the
protocol method that reports it. Each call builds a fresh ``dict`` so the
frozen suggestion dataclass never shares a mutable table with the caller or a
later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    SpecificColumnTypeSuggestion,
)


class PostgresSpecificColumnTypeSuggestionMixin:
    """This server's own value classes -> their column classes."""

    def suggest_specific_column_types(self) -> SpecificColumnTypeSuggestion:
        """This server's own value classes -> their column classes.

        A field annotated with a PostgreSQL value class (``Point``,
        ``PostgresXML``, ``PostgresMoney``) resolves without a declaration.
        The range wrappers are absent on purpose -- see
        :data:`POSTGRES_SPECIFIC_COLUMN_TYPES`.
        """
        from ..mixins.column_type import POSTGRES_SPECIFIC_COLUMN_TYPES

        return SpecificColumnTypeSuggestion(table=dict(POSTGRES_SPECIFIC_COLUMN_TYPES))


__all__ = ["PostgresSpecificColumnTypeSuggestionMixin"]
