# src/rhosocial/activerecord/backend/impl/postgres/suggestion/specific_data_type_suggestion.py
"""PostgreSQL's extra data-type answers, as a suggestion mixin.

The table lives in :mod:`data_type_suggestions`; this module holds only the
protocol method that reports it. Each call builds a fresh ``dict`` so the
frozen suggestion dataclass never shares a mutable table with the caller or a
later call.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    SpecificDataTypeSuggestion,
)


class PostgresSpecificDataTypeSuggestionMixin:
    """Storage declarations for PostgreSQL's own value classes."""

    def suggest_specific_data_types(self) -> SpecificDataTypeSuggestion:
        from .data_type_suggestions import POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS

        return SpecificDataTypeSuggestion(table=dict(POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS))


__all__ = ["PostgresSpecificDataTypeSuggestionMixin"]
