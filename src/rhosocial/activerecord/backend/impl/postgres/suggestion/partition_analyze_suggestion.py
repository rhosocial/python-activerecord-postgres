# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_analyze_suggestion.py
"""PostgreSQL's ``analyze`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionAnalyzeRequest, PartitionAnalyzeSuggestion, PartitionOperation
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionAnalyzeSuggestionMixin"]

_REASON = "PostgreSQL has no per-partition ANALYZE; ANALYZE covers the table"
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionAnalyzeSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse per-partition ANALYZE: the table is the ANALYZE target."""

    def suggest_partition_analyze(
        self, request: PartitionAnalyzeRequest
    ) -> PartitionAnalyzeSuggestion:
        return _unspellable(request, PartitionAnalyzeSuggestion, _REASON, _ALTERNATIVES)
