# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_table_alter_suggestion.py
"""PostgreSQL's partition table alter suggestion.

PostgreSQL cannot ALTER a table's partitioning scheme in place: changing a
parent's strategy is a rebuild (new table + copy + swap), not one of the modelled
DDL expression statements. The honest answer is the explicit "no such mechanism"
state.
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionFallback,
    PartitionProperty,
    PartitionRequest,
    PartitionTableAlterSuggestion,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionTableAlterSuggestionMixin"]


class PostgresPartitionTableAlterSuggestionMixin(PostgresPartitionSuggestionBase):
    """Answer PostgreSQL's lack of in-place partition scheme alter explicitly."""

    def suggest_partition_table_alter(
        self, request: PartitionRequest
    ) -> PartitionTableAlterSuggestion:
        """PostgreSQL cannot ALTER a table's partitioning scheme in place.

        Changing a parent's strategy is a rebuild (new table + copy + swap),
        not one of the modelled DDL expression statements, so the honest answer
        is the explicit "no such mechanism" state; the fallback kind names the
        rebuild and the reason spells it out.
        """
        reason = (
            "PostgreSQL cannot change a table's partitioning scheme in place; "
            "that requires a rebuild (new table + copy + swap), which is not "
            "a modelled ALTER statement, so the table is rebuilt as a new "
            "partitioned table and its data copied."
        )
        reasons = {
            PartitionProperty.TABLE: (
                "an in-place ALTER cannot apply a new partitioning scheme to the existing table."
            ),
            PartitionProperty.STRATEGY: (
                "the partitioning strategy is fixed at CREATE TABLE time "
                "and cannot be changed by ALTER."
            ),
        }
        return PartitionTableAlterSuggestion(
            False,
            alternatives=(PartitionFallback.REBUILD,),
            reason=reason,
            property_reports=partition_property_reports(
                request.requested,
                (),
                {prop: reasons.get(prop, reason) for prop in request.requested},
            ),
        )
