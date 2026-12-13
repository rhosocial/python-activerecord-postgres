# src/rhosocial/activerecord/backend/impl/postgres/suggestion/specific_data_adapter_suggestion.py
"""PostgreSQL's extra adapter answer.

No value class of this backend's own needs a conversion beyond the portable
baseline, so the table is empty. It is still a distinct frozen dataclass, kept
apart from :meth:`PostgresDataAdapterSuggestionMixin.suggest_data_adapters`
so "the framework has an answer" stays distinguishable from "this backend has
one of its own".
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    SpecificDataAdapterSuggestion,
)


class PostgresSpecificDataAdapterSuggestionMixin:
    """No backend-owned extra adapter types."""

    def suggest_specific_data_adapters(self) -> SpecificDataAdapterSuggestion:
        return SpecificDataAdapterSuggestion(table={})


__all__ = ["PostgresSpecificDataAdapterSuggestionMixin"]
