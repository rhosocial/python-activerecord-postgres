# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_sub_drop_suggestion.py
"""PostgreSQL's ``sub_drop`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionSubDropRequest, PartitionSubDropSuggestion
from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionSubDropSuggestionMixin"]


class PostgresPartitionSubDropSuggestionMixin(PostgresPartitionSuggestionBase):
    """Drop a nested partition as the child table it is.

    The child-table strategy matches ``drop``: a leaf is detached and dropped,
    and a child that is itself partitioned is dropped with CASCADE.
    """

    def suggest_partition_sub_drop(
        self, request: PartitionSubDropRequest
    ) -> PartitionSubDropSuggestion:
        return self._drop_answer(
            request,
            PartitionSubDropSuggestion,
            self.supports_drop_subpartition(),
        )
