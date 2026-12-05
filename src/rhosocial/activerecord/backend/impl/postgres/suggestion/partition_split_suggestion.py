# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_split_suggestion.py
"""PostgreSQL's partition split suggestion.

Community PostgreSQL has no ``SPLIT PARTITION`` statement on any version: the
``ALTER TABLE`` reference lists only ATTACH PARTITION and DETACH PARTITION for
partition maintenance, and a split is spelled by detaching the source and
attaching the replacement partitions. ``SPLIT PARTITION`` is Oracle Database
syntax; Oracle-compatible forks such as EDB Postgres Advanced Server carry it,
which is where the earlier claim that PostgreSQL gained it in 17 came from.
Do not restore that claim for this backend. This is also unrelated to the
MySQL-style ``REORGANIZE PARTITION`` operation reported by
``supports_reorganize_partition``.

The engine-neutral answer is therefore the explicit "no such mechanism"
(``False``), not "no action needed" (``None``).
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionFallback,
    PartitionProperty,
    PartitionRequest,
    PartitionSplitSuggestion,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionSplitSuggestionMixin"]


class PostgresPartitionSplitSuggestionMixin(PostgresPartitionSuggestionBase):
    """Report community PostgreSQL's lack of a partition split statement."""

    def suggest_partition_split(self, request: PartitionRequest) -> PartitionSplitSuggestion:
        """Report that community PostgreSQL has no ``SPLIT PARTITION`` DDL.

        The ``ALTER TABLE`` reference exposes only ATTACH PARTITION and DETACH
        PARTITION for partition maintenance, so a split has to be performed as
        a detached source plus attached replacement partitions. The answer is
        the explicit "no such mechanism" on every server version; the
        fallback kind names that mechanism, the reason spells it out.
        """
        reason = (
            "community PostgreSQL has no SPLIT PARTITION statement on any "
            "version; the ALTER TABLE reference offers only ATTACH PARTITION "
            "and DETACH PARTITION for partition maintenance, so a split is "
            "performed by detaching the source partition and attaching the "
            "replacement partitions."
        )
        reasons = {
            PartitionProperty.TABLE: "no split statement consumes the table name.",
            PartitionProperty.SOURCE: "no split statement consumes the source partition.",
            PartitionProperty.TARGET: "no split statement consumes the target partitions.",
        }
        return PartitionSplitSuggestion(
            False,
            alternatives=(PartitionFallback.DETACH_ATTACH,),
            reason=reason,
            property_reports=partition_property_reports(
                request.requested,
                (),
                {prop: reasons.get(prop, reason) for prop in request.requested},
            ),
        )
