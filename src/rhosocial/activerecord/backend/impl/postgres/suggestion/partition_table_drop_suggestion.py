# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_table_drop_suggestion.py
"""PostgreSQL's partition table drop suggestion.

The whole partitioned parent goes with a single ``DROP TABLE``. A request with no
parent name has no PostgreSQL mechanism, so the answer is the explicit
"unsupported" state.
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionTableDropSuggestion,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionTableDropSuggestionMixin"]


class PostgresPartitionTableDropSuggestionMixin(PostgresPartitionSuggestionBase):
    """Drop the whole partitioned parent with a single DROP TABLE."""

    def suggest_partition_table_drop(
        self, request: PartitionRequest
    ) -> PartitionTableDropSuggestion:
        """Drop the whole partitioned parent with a single DROP TABLE."""
        from ....expression.objects import Table
        from ....expression.statements import DropTableStatement

        parent = getattr(request.table, "name", request.table)
        if not parent:
            reason = "the plan names no partitioned parent table, so there is nothing to drop."
            reasons = {PartitionProperty.TABLE: "the plan names no partitioned parent table."}
            return PartitionTableDropSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    (),
                    {prop: reasons.get(prop, reason) for prop in request.requested},
                ),
            )
        statement = DropTableStatement(
            self,
            Table(self, parent, schema_name=getattr(request.table, "schema_name", None)),
            if_exists=True,
        )
        return PartitionTableDropSuggestion(
            (statement,),
            property_reports=partition_property_reports(
                request.requested, (PartitionProperty.TABLE,)
            ),
        )
