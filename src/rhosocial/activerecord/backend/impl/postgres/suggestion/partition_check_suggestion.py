# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_check_suggestion.py
"""PostgreSQL's ``check`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionCheckRequest, PartitionCheckSuggestion, PartitionOperation
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionCheckSuggestionMixin"]

_REASON = (
    "PostgreSQL has no per-partition CHECK; partition integrity is "
    "verified by querying the catalog, not by a CHECK statement."
)
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionCheckSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse CHECK: integrity is verified through the catalog."""

    def suggest_partition_check(
        self, request: PartitionCheckRequest
    ) -> PartitionCheckSuggestion:
        return _unspellable(request, PartitionCheckSuggestion, _REASON, _ALTERNATIVES)
