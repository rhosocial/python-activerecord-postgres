# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_detach_suggestion.py
"""PostgreSQL's ``detach`` partition suggestion."""

from __future__ import annotations

from ....suggestion import (
    PartitionDetachRequest,
    PartitionDetachSuggestion,
    PartitionOperation,
    PartitionProperty,
)
from ._common import (
    PostgresPartitionSuggestionBase,
    _refused,
    _table_name,
    _table_schema,
    _valued,
)

__all__ = ["PostgresPartitionDetachSuggestionMixin"]


class PostgresPartitionDetachSuggestionMixin(PostgresPartitionSuggestionBase):
    """Detach a partition with ``ALTER TABLE ... DETACH PARTITION``."""

    def suggest_partition_detach(
        self, request: PartitionDetachRequest
    ) -> PartitionDetachSuggestion:
        from ..expression.statements.ddl.partition import PostgresDetachPartitionStatement

        parent = _table_name(request.table)
        honoured = [PartitionProperty.TABLE] if parent else []
        reasons = {PartitionProperty.TABLE: "the plan names no parent table to detach from"}
        if not parent:
            return _refused(
                request,
                PartitionDetachSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        names = [str(name) for name in request.names] if request.names else []
        if not names:
            return _refused(
                request,
                PartitionDetachSuggestion,
                honoured=tuple(honoured),
                reasons={PartitionProperty.NAMES: "no partition name was supplied"},
            )
        if not self.supports_detach_partition():
            return _refused(
                request,
                PartitionDetachSuggestion,
                honoured=tuple(honoured),
                reasons={PartitionProperty.NAMES: "the server reports no detach support"},
            )
        concurrently = bool(request.concurrently) and bool(self.supports_detach_partition_concurrently())
        if request.concurrently and not concurrently:
            return _refused(
                request,
                PartitionDetachSuggestion,
                alternatives=(PartitionOperation.DETACH,),
                honoured=tuple(honoured),
                reasons={
                    PartitionProperty.CONCURRENTLY: (
                        "the server reports no concurrent detach support; DETACH "
                        "PARTITION CONCURRENTLY arrived in PostgreSQL 14"
                    )
                },
            )
        return _valued(
            request,
            PartitionDetachSuggestion,
            (
                PostgresDetachPartitionStatement(
                    self,
                    partition_name=names[0],
                    parent_table=parent,
                    schema=_table_schema(request.table),
                    parent_schema=_table_schema(request.table),
                    concurrently=concurrently,
                ),
            ),
            honoured=tuple(honoured) + (PartitionProperty.NAMES,),
        )
