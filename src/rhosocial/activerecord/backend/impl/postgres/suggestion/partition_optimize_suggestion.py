# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_optimize_suggestion.py
"""PostgreSQL's ``optimize`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionOperation, PartitionOptimizeRequest, PartitionOptimizeSuggestion
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionOptimizeSuggestionMixin"]

_REASON = (
    "PostgreSQL has no per-partition OPTIMIZE; VACUUM covers the "
    "table, and a partition can be named as a VACUUM target only "
    "through SQL text rather than a modelled statement."
)
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionOptimizeSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse per-partition OPTIMIZE: VACUUM is table-level."""

    def suggest_partition_optimize(
        self, request: PartitionOptimizeRequest
    ) -> PartitionOptimizeSuggestion:
        return _unspellable(request, PartitionOptimizeSuggestion, _REASON, _ALTERNATIVES)
