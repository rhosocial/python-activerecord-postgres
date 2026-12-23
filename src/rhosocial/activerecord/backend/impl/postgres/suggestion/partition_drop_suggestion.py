# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_drop_suggestion.py
"""PostgreSQL's ``drop`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionDropRequest, PartitionDropSuggestion
from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionDropSuggestionMixin"]


class PostgresPartitionDropSuggestionMixin(PostgresPartitionSuggestionBase):
    """Detach-then-drop a leaf partition, or cascade-drop a subtree."""

    def suggest_partition_drop(
        self, request: PartitionDropRequest
    ) -> PartitionDropSuggestion:
        return self._drop_answer(request, PartitionDropSuggestion, self.supports_drop_partition())
