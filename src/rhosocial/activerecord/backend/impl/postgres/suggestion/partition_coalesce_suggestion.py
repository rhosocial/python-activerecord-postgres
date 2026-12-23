# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_coalesce_suggestion.py
"""PostgreSQL's ``coalesce`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionCoalesceRequest, PartitionCoalesceSuggestion, PartitionOperation
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionCoalesceSuggestionMixin"]

_REASON = (
    "PostgreSQL has no COALESCE PARTITION statement; a hash "
    "partition's modulus is fixed at CREATE TABLE time and can only "
    "be changed by a rebuild."
)
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionCoalesceSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse COALESCE: the hash modulus is fixed at CREATE TABLE time."""

    def suggest_partition_coalesce(
        self, request: PartitionCoalesceRequest
    ) -> PartitionCoalesceSuggestion:
        return _unspellable(request, PartitionCoalesceSuggestion, _REASON, _ALTERNATIVES)
