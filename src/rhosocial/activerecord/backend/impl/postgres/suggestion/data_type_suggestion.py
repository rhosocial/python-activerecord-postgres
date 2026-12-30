# src/rhosocial/activerecord/backend/impl/postgres/suggestion/data_type_suggestion.py
"""PostgreSQL's suggested data types, as a suggestion mixin.

The table lives in :mod:`data_type_suggestions`; this module holds only the
protocol method that reports it. Each call creates a fresh ``dict`` of typed
entries so the frozen suggestion value never shares a mutable table with the
caller or a later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    DataTypeEntry,
    DataTypeRequest,
    DataTypeSuggestion,
    TypeFallback,
    data_type_answer,
)

from ._type_answers import entry_table, table_reports

__all__ = ["PostgresDataTypeSuggestionMixin"]

_DEFAULT_REQUEST = DataTypeRequest()

_REFUSAL_ALTERNATIVES = (
    TypeFallback.OTHER_DECLARATION,
    TypeFallback.SUPPLY_DECLARATION,
)
_REFUSAL_REASON = (
    "no PostgreSQL storage declaration is recorded for this Python type; "
    "choose another declaration or supply one with UseSqlType."
)


class PostgresDataTypeSuggestionMixin:
    """PostgreSQL's answer to "what declaration does a bare field get here"."""

    def suggest_data_types(self, request: DataTypeRequest = _DEFAULT_REQUEST) -> DataTypeSuggestion:
        """Answer the framework-modelled declarations for *request*."""
        from .data_type_suggestions import POSTGRES_DATA_TYPE_SUGGESTIONS

        table = entry_table(
            POSTGRES_DATA_TYPE_SUGGESTIONS,
            DataTypeEntry,
            _REFUSAL_ALTERNATIVES,
            _REFUSAL_REASON,
        )
        return data_type_answer(table, request, DataTypeSuggestion, table_reports(request, table))
