# src/rhosocial/activerecord/backend/impl/postgres/suggestion/column_type_suggestion.py
"""PostgreSQL's column-class answers, as a suggestion mixin.

The tables themselves live in :mod:`..mixins.column_type`; this module holds
only the protocol methods that report the framework-modelled entries. The extra
entries are answered by :class:`PostgresSpecificColumnTypeSuggestionMixin`,
which this class inherits so the composed mixin keeps both. Each call creates a
fresh ``dict`` of typed entries so the frozen suggestion value never shares a
mutable table with the caller or a later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeEntry,
    ColumnTypeRequest,
    ColumnTypeSuggestion,
    TypeFallback,
)

from ._type_answers import entry_table, table_reports
from .specific_column_type_suggestion import PostgresSpecificColumnTypeSuggestionMixin

__all__ = ["PostgresColumnTypeSuggestionMixin"]

_DEFAULT_REQUEST = ColumnTypeRequest()

#: What a caller can do when a framework type has no column class here.
_REFUSAL_ALTERNATIVES = (
    TypeFallback.OTHER_COLUMN_CLASS,
    TypeFallback.SUPPLY_DECLARATION,
)
_REFUSAL_REASON = (
    "no PostgreSQL column class is recorded for this Python type; "
    "choose another column class or declare one with UseColumnType."
)


class PostgresColumnTypeSuggestionMixin(PostgresSpecificColumnTypeSuggestionMixin):
    """Report the Python-type -> column-class tables PostgreSQL owns."""

    def suggest_column_types(
        self, request: ColumnTypeRequest = _DEFAULT_REQUEST
    ) -> ColumnTypeSuggestion:
        """Answer the framework-modelled column classes for *request*."""
        from ..mixins.column_type import POSTGRES_COLUMN_TYPES

        table = entry_table(
            POSTGRES_COLUMN_TYPES,
            ColumnTypeEntry,
            _REFUSAL_ALTERNATIVES,
            _REFUSAL_REASON,
        )
        return ColumnTypeSuggestion.from_table(table, request, table_reports(request, table))
