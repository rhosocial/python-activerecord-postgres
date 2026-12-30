# src/rhosocial/activerecord/backend/impl/postgres/suggestion/specific_data_type_suggestion.py
"""PostgreSQL's extra data-type answers, as a suggestion mixin.

The table lives in :mod:`data_type_suggestions`; this module holds only the
protocol method that reports it. Each call creates a fresh ``dict`` of typed
entries so the frozen suggestion value never shares a mutable table with the
caller or a later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    DataTypeEntry,
    SpecificDataTypeRequest,
    SpecificDataTypeSuggestion,
    TypeFallback,
    data_type_answer,
)

from ._type_answers import entry_table, table_reports

__all__ = ["PostgresSpecificDataTypeSuggestionMixin"]

_DEFAULT_REQUEST = SpecificDataTypeRequest()

_REFUSAL_ALTERNATIVES = (
    TypeFallback.OTHER_DECLARATION,
    TypeFallback.SUPPLY_DECLARATION,
)
_REFUSAL_REASON = (
    "no PostgreSQL storage declaration is recorded for this server value type; "
    "choose another declaration or supply one with UseSqlType."
)


class PostgresSpecificDataTypeSuggestionMixin:
    """Storage declarations for PostgreSQL's own value classes."""

    def suggest_specific_data_types(
        self, request: SpecificDataTypeRequest = _DEFAULT_REQUEST
    ) -> SpecificDataTypeSuggestion:
        """Answer this server's own value classes for *request*."""
        from .data_type_suggestions import POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS

        table = entry_table(
            POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS,
            DataTypeEntry,
            _REFUSAL_ALTERNATIVES,
            _REFUSAL_REASON,
        )
        return data_type_answer(
            table, request, SpecificDataTypeSuggestion, table_reports(request, table)
        )
