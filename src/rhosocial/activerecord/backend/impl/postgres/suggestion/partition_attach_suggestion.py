# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_attach_suggestion.py
"""PostgreSQL's ``attach`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionAttachRequest, PartitionAttachSuggestion, PartitionProperty
from ..partition.plan import PartitionSpec
from ._common import (
    PostgresPartitionSuggestionBase,
    _refused,
    _table_name,
    _table_schema,
    _valued,
)

__all__ = ["PostgresPartitionAttachSuggestionMixin"]


class PostgresPartitionAttachSuggestionMixin(PostgresPartitionSuggestionBase):
    """Attach a standalone table with ``ALTER TABLE ... ATTACH PARTITION``."""

    def suggest_partition_attach(
        self, request: PartitionAttachRequest
    ) -> PartitionAttachSuggestion:
        from ..expression.statements.ddl.partition import PostgresAttachPartitionStatement

        parent = _table_name(request.table)
        honoured = [PartitionProperty.TABLE] if parent else []
        reasons = {PartitionProperty.TABLE: "the plan names no parent table to attach to"}
        if not parent:
            return _refused(
                request,
                PartitionAttachSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        names = [str(name) for name in request.names] if request.names else []
        if not names:
            return _refused(
                request,
                PartitionAttachSuggestion,
                honoured=tuple(honoured),
                reasons={PartitionProperty.NAMES: "no partition name was supplied"},
            )
        if not self.supports_attach_partition():
            return _refused(
                request,
                PartitionAttachSuggestion,
                honoured=tuple(honoured),
                reasons={PartitionProperty.NAMES: "the server reports no attach support"},
            )
        word = self._suggestion_strategy(request.strategy, None)
        if word is None:
            return _refused(
                request,
                PartitionAttachSuggestion,
                honoured=tuple(honoured),
                reasons={
                    PartitionProperty.STRATEGY: (
                        "the requested strategy has no partitioning mechanism"
                    )
                },
            )
        # The FOR VALUES facts a request may name come from its spec; a spec
        # that supplies no bounds cannot produce a statement.
        spec = request.definitions[0] if request.definitions else None
        bounds = dict(spec.bounds) if isinstance(spec, PartitionSpec) else {}
        if not bounds:
            return _refused(
                request,
                PartitionAttachSuggestion,
                honoured=tuple(honoured),
                reasons={
                    PartitionProperty.DEFINITIONS: "no spec carries FOR VALUES bounds"
                },
            )
        return _valued(
            request,
            PartitionAttachSuggestion,
            (
                PostgresAttachPartitionStatement(
                    self,
                    partition_name=names[0],
                    parent_table=parent,
                    partition_type=word,
                    partition_values=bounds,
                    schema=_table_schema(request.table),
                    parent_schema=_table_schema(request.table),
                ),
            ),
            honoured=tuple(honoured) + (PartitionProperty.NAMES,),
        )
