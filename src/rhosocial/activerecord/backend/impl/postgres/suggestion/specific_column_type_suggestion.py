# src/rhosocial/activerecord/backend/impl/postgres/suggestion/specific_column_type_suggestion.py
"""PostgreSQL's extra column-class answers, as a suggestion mixin.

The table lives in :mod:`..mixins.column_type`; this module holds only the
protocol method that reports it. Each call creates a fresh ``dict`` of typed
entries so the frozen suggestion value never shares a mutable table with the
caller or a later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ColumnTypeEntry,
    SpecificColumnTypeRequest,
    SpecificColumnTypeSuggestion,
    TypeFallback,
)

from ._type_answers import entry_table, table_reports

__all__ = ["PostgresSpecificColumnTypeSuggestionMixin"]

_DEFAULT_REQUEST = SpecificColumnTypeRequest()

_REFUSAL_ALTERNATIVES = (
    TypeFallback.OTHER_COLUMN_CLASS,
    TypeFallback.SUPPLY_DECLARATION,
)
_REFUSAL_REASON = (
    "no PostgreSQL column class is recorded for this server value type; "
    "choose another column class or declare one with UseColumnType."
)


class PostgresSpecificColumnTypeSuggestionMixin:
    """This server's own value classes -> their column classes."""

    def suggest_specific_column_types(
        self, request: SpecificColumnTypeRequest = _DEFAULT_REQUEST
    ) -> SpecificColumnTypeSuggestion:
        """This server's own value classes -> their column classes.

        A field annotated with a PostgreSQL value class (``Point``,
        ``PostgresXML``, ``PostgresMoney``) resolves without a declaration.
        The range wrappers are absent on purpose -- see
        :data:`POSTGRES_SPECIFIC_COLUMN_TYPES`.
        """
        from ..mixins.column_type import POSTGRES_SPECIFIC_COLUMN_TYPES

        table = entry_table(
            POSTGRES_SPECIFIC_COLUMN_TYPES,
            ColumnTypeEntry,
            _REFUSAL_ALTERNATIVES,
            _REFUSAL_REASON,
        )
        return SpecificColumnTypeSuggestion.from_table(
            table, request, table_reports(request, table)
        )
