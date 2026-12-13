# src/rhosocial/activerecord/backend/impl/postgres/suggestion/column_type_suggestion.py
"""PostgreSQL's column-class answers, as a suggestion mixin.

The tables themselves live in :mod:`..mixins.column_type`; this module holds
only the protocol method that reports the framework-modelled entries. The
extra entries are answered by
:class:`PostgresSpecificColumnTypeSuggestionMixin`, which this class inherits so
the old composed mixin keeps both. Each call builds a fresh ``dict`` so the
frozen suggestion dataclass never shares a mutable table with the caller or a
later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeSuggestion,
)

from .specific_column_type_suggestion import PostgresSpecificColumnTypeSuggestionMixin


class PostgresColumnTypeSuggestionMixin(PostgresSpecificColumnTypeSuggestionMixin):
    """Report the Python-type -> column-class tables PostgreSQL owns."""

    def suggest_column_types(self) -> ColumnTypeSuggestion:
        from ..mixins.column_type import POSTGRES_COLUMN_TYPES

        return ColumnTypeSuggestion(table=dict(POSTGRES_COLUMN_TYPES))


__all__ = ["PostgresColumnTypeSuggestionMixin"]
