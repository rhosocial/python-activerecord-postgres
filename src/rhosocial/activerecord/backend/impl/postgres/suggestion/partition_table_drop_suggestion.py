# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_table_drop_suggestion.py
"""PostgreSQL's whole-partitioned-table drop suggestion.

The partition operation has its own request and value class, so it creates its
own ``DROP TABLE`` statement instead of borrowing the table-lifecycle method:
one operation, one protocol, one method.
"""

from __future__ import annotations

from ....expression.objects import Table
from ....expression.statements import DropTableStatement
from ....suggestion import (
    PartitionOperation,
    PartitionProperty,
    PartitionTableDropRequest,
    PartitionTableDropSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
    partition_property_reports,
)

__all__ = ["PostgresPartitionTableDropSuggestionMixin"]


class PostgresPartitionTableDropSuggestionMixin:
    """Answer the whole-table drop through the partition operation's value."""

    def suggest_partition_table_drop(
        self, request: PartitionTableDropRequest
    ) -> PartitionTableDropSuggestion:
        table = request.table
        statement = DropTableStatement(self, table) if isinstance(table, Table) else None
        supported = statement is not None and self.supports_drop_table()
        reports = partition_property_reports(
            request.requested,
            (PartitionProperty.TABLE,) if isinstance(table, Table) else (),
            {
                name: (
                    "DROP TABLE needs an expression Table reference"
                    if str(name) in {str(item) for item in PartitionProperty}
                    else "the requested partition property was not supplied"
                )
                for name in request.requested
            },
        )
        if supported:
            return PartitionTableDropSuggestion(
                status=SuggestionAnswerStatus.SATISFIED,
                state=SuggestionValueState.VALUED,
                operations=(statement,),
                property_reports=reports,
            )
        return PartitionTableDropSuggestion(
            status=SuggestionAnswerStatus.REFUSED,
            state=SuggestionValueState.ABSENT,
            alternatives=(PartitionOperation.TABLE_DROP,),
            property_reports=reports,
        )
