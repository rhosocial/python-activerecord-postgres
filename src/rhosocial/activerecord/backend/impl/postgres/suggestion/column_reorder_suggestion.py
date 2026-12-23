# src/rhosocial/activerecord/backend/impl/postgres/suggestion/column_reorder_suggestion.py
"""PostgreSQL's column-reorder answer.

The ``ALTER TABLE`` reference has no column-position clause: there is no
``AFTER`` / ``BEFORE`` / ``FIRST`` form to move an existing column in place. The
in-place primitives are ``RENAME COLUMN`` and ``ALTER COLUMN ... TYPE``; changing
a column's *position* is a table rebuild (new table, copy, swap). The honest
answer is therefore an explicit refusal for every real reorder, and the
refusal names the ``REBUILD`` fallback kind while its reason spells the rebuild
out. A request with no change is not a refusal: it is an absent answer.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ChangePointFallback,
    ColumnReorderRequest,
    ColumnReorderSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    change_point_reports,
)

__all__ = ["PostgresColumnReorderSuggestionMixin"]


def _has_change(request: ColumnReorderRequest) -> bool:
    """Whether the request states an actual reorder."""
    if request.reordered_columns:
        return True
    if request.old_order and request.new_order:
        return request.old_order != request.new_order
    if request.old_fields and request.new_fields:
        return tuple(request.old_fields) != tuple(request.new_fields)
    return False


class PostgresColumnReorderSuggestionMixin:
    """Report PostgreSQL's lack of an in-place column-reorder statement."""

    def suggest_column_reorder(self, request: ColumnReorderRequest) -> ColumnReorderSuggestion:
        """There is no column-position clause; reordering needs a table rebuild.

        ``ALTER TABLE ... RENAME COLUMN`` and ``ALTER COLUMN ... SET DATA TYPE``
        are the only in-place column primitives PostgreSQL offers; neither
        changes a column's ordinal position. Moving a column requires rebuilding
        the table, which is not one of the modelled single-action statements, so
        a real reorder is refused and names the rebuild as the available
        alternative. An unchanged order has nothing to refuse.
        """
        if not _has_change(request):
            return ColumnReorderSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.ABSENT,
                reason="the column order is unchanged",
                property_reports=change_point_reports(request.requested, request.requested),
            )
        reason = (
            "PostgreSQL has no column-position clause: RENAME COLUMN and "
            "SET DATA TYPE cannot change a column's ordinal position, so moving "
            "a column requires a table rebuild -- rebuild the table with the "
            "wanted column order."
        )
        return ColumnReorderSuggestion(
            SuggestionAnswerStatus.REFUSED,
            SuggestionValueState.ABSENT,
            alternatives=(ChangePointFallback.REBUILD,),
            reason=reason,
            property_reports=change_point_reports(
                request.requested,
                (),
                {name: reason for name in request.requested},
            ),
        )
