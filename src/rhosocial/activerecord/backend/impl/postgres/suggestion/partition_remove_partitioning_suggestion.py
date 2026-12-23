# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_remove_partitioning_suggestion.py
"""PostgreSQL's ``remove_partitioning`` suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import (
    PartitionOperation,
    PartitionRemovePartitioningRequest,
    PartitionRemovePartitioningSuggestion,
)
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionRemovePartitioningSuggestionMixin"]

_REASON = (
    "PostgreSQL cannot change a table's partitioning scheme in place; "
    "that requires a rebuild (new table + copy + swap), which is not "
    "a modelled ALTER statement, so the table is rebuilt as a new "
    "partitioned table and its data copied."
)
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionRemovePartitioningSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse REMOVE PARTITIONING: only a data-preserving rebuild can do it."""

    def suggest_partition_remove_partitioning(
        self, request: PartitionRemovePartitioningRequest
    ) -> PartitionRemovePartitioningSuggestion:
        return _unspellable(
            request, PartitionRemovePartitioningSuggestion, _REASON, _ALTERNATIVES
        )
