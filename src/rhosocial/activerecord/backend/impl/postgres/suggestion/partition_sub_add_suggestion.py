# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_sub_add_suggestion.py
"""PostgreSQL's ``sub_add`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionSubAddRequest, PartitionSubAddSuggestion
from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionSubAddSuggestionMixin"]


class PostgresPartitionSubAddSuggestionMixin(PostgresPartitionSuggestionBase):
    """Add a nested partition as one more child table under a partitioned child.

    PostgreSQL has no ``ADD SUBPARTITION`` word. The child-table strategy is the
    same as ``add``: a nested partition is declared with
    ``CREATE TABLE ... PARTITION OF``, optionally carrying its own ``PARTITION
    BY`` clause.
    """

    def suggest_partition_sub_add(
        self, request: PartitionSubAddRequest
    ) -> PartitionSubAddSuggestion:
        return self._add_answer(
            request,
            PartitionSubAddSuggestion,
            self.supports_add_subpartition(),
        )
