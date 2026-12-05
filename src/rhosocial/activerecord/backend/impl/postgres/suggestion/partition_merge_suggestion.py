# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_merge_suggestion.py
"""PostgreSQL's partition merge suggestion.

Community PostgreSQL has no ``MERGE PARTITIONS`` statement on any version: the
``ALTER TABLE`` reference lists only ATTACH PARTITION and DETACH PARTITION for
partition maintenance, and MERGE is spelled by detaching the sources and
attaching the replacement partition. ``MERGE PARTITIONS`` is Oracle Database
syntax; Oracle-compatible forks such as EDB Postgres Advanced Server carry it,
which is where the earlier claim that PostgreSQL gained it in 14 came from.
Do not restore that claim for this backend.

The engine-neutral answer is therefore the explicit "no such mechanism"
(``False``), not "no action needed" (``None``).
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionFallback,
    PartitionMergeSuggestion,
    PartitionProperty,
    PartitionRequest,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionMergeSuggestionMixin"]


class PostgresPartitionMergeSuggestionMixin(PostgresPartitionSuggestionBase):
    """Report community PostgreSQL's lack of a partition merge statement."""

    def suggest_partition_merge(self, request: PartitionRequest) -> PartitionMergeSuggestion:
        """Report that community PostgreSQL has no ``MERGE PARTITIONS`` DDL.

        The ``ALTER TABLE`` reference exposes only ATTACH PARTITION and DETACH
        PARTITION for partition maintenance, so a merge has to be performed as
        detached sources plus an attached replacement partition. The answer is
        the explicit "no such mechanism" on every server version; the fallback
        kind names that mechanism, the reason spells it out.
        """
        reason = (
            "community PostgreSQL has no MERGE PARTITIONS statement on any "
            "version; the ALTER TABLE reference offers only ATTACH PARTITION "
            "and DETACH PARTITION for partition maintenance, so a merge is "
            "performed by detaching the source partitions and attaching one "
            "replacement partition."
        )
        reasons = {
            PartitionProperty.STRATEGY: (
                "no merge statement consumes the partitioning strategy; "
                "the replacement partition is built with attach DDL."
            ),
        }
        return PartitionMergeSuggestion(
            False,
            alternatives=(PartitionFallback.DETACH_ATTACH,),
            reason=reason,
            property_reports=partition_property_reports(
                request.requested,
                (),
                {prop: reasons.get(prop, reason) for prop in request.requested},
            ),
        )
