# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_retention_suggestion.py
"""PostgreSQL's ``retention`` partition suggestion."""

from __future__ import annotations

from datetime import date, datetime

from ....suggestion import (
    PartitionProperty,
    PartitionRetentionRequest,
    PartitionRetentionSuggestion,
    PartitionStrategy,
)
from ._common import (
    PostgresPartitionSuggestionBase,
    _no_action,
    _refused,
    _table_name,
    _table_schema,
    _valued,
)
from ..partition.plan import PartitionSpec

__all__ = ["PostgresPartitionRetentionSuggestionMixin"]


class PostgresPartitionRetentionSuggestionMixin(PostgresPartitionSuggestionBase):
    """Retire dated RANGE partitions by detaching then dropping each one."""

    def suggest_partition_retention(
        self, request: PartitionRetentionRequest
    ) -> PartitionRetentionSuggestion:
        word = self._suggestion_strategy(request.strategy, None)
        parent = _table_name(request.table)
        honoured = []
        if word is not None:
            honoured.append(PartitionProperty.STRATEGY)
        if request.cutoff is not None:
            honoured.append(PartitionProperty.CUTOFF)
        if parent:
            honoured.append(PartitionProperty.TABLE)
        if request.definitions:
            honoured.append(PartitionProperty.DEFINITIONS)
        reasons = {
            PartitionProperty.STRATEGY: "retention has a mechanism only for RANGE partitioning.",
            PartitionProperty.CUTOFF: "no date cutoff can be evaluated without a RANGE partition.",
            PartitionProperty.DEFINITIONS: (
                "retention does not consume concrete definitions outside a RANGE strategy."
            ),
            PartitionProperty.TABLE: "the plan names no partitioned parent table.",
        }
        if word != PartitionStrategy.RANGE.value:
            reason = (
                "retention is date-bound and implemented only for RANGE "
                "partitions; LIST and HASH partitions carry no dated cutoff."
            )
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons={prop: reasons.get(prop, reason) for prop in request.requested},
            )
        if request.cutoff is None:
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        candidates = []
        for spec in request.definitions:
            if not isinstance(spec, PartitionSpec):
                continue
            bound = spec.range_end
            if bound is None:
                bound = (spec.bounds or {}).get("to")
            if not isinstance(bound, (date, datetime)):
                continue
            if bound <= request.cutoff:
                candidates.append(spec)
        if not candidates:
            return _no_action(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        if not self.supports_drop_partition():
            return _refused(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons={PartitionProperty.DEFINITIONS: "the server reports no drop support"},
            )
        operations = []
        for spec in candidates:
            if not isinstance(spec, PartitionSpec):
                continue
            name = spec.name
            spec_parent = spec.parent or parent
            if not name or not spec_parent:
                continue
            operations.extend(
                self._suggestion_drop_chain(
                    name, spec_parent, _table_schema(request.table)
                )
            )
        if not operations:
            return _no_action(
                request,
                PartitionRetentionSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        return _valued(
            request,
            PartitionRetentionSuggestion,
            tuple(operations),
            honoured=tuple(honoured),
        )
