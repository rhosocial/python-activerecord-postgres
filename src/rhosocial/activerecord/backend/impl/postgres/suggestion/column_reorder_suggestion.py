# src/rhosocial/activerecord/backend/impl/postgres/suggestion/column_reorder_suggestion.py
"""PostgreSQL's column-reorder answer.

The ``ALTER TABLE`` reference has no column-position clause: there is no
``AFTER`` / ``BEFORE`` / ``FIRST`` form to move an existing column in place. The
in-place primitives are ``RENAME COLUMN`` and ``ALTER COLUMN ... TYPE``; changing
a column's *position* is a table rebuild (new table, copy, swap). The honest
answer is therefore the explicit "unsupported" state for every point, and the
refusal names the ``REBUILD`` fallback kind while its reason spells the rebuild
out.
"""

from dataclasses import replace

from rhosocial.activerecord.backend.suggestion import (
    ChangePointFallback,
    ColumnReorderSuggestion,
    suggestion_property_reports,
)

__all__ = ["PostgresColumnReorderSuggestionMixin"]

#: The point fields this answer reads when it decides to refuse.
_PROPERTIES = ("table_name", "old_fields", "new_fields")


class PostgresColumnReorderSuggestionMixin:
    """Report PostgreSQL's lack of an in-place column-reorder statement."""

    def suggest_column_reorder(self, point: ColumnReorderSuggestion) -> ColumnReorderSuggestion:
        """There is no column-position clause; reordering needs a table rebuild.

        ``ALTER TABLE ... RENAME COLUMN`` and ``ALTER COLUMN ... SET DATA TYPE``
        are the only in-place column primitives PostgreSQL offers; neither
        changes a column's ordinal position. Moving a column requires rebuilding
        the table, which is not one of the modelled single-action statements, so
        the answer is ``False`` (explicitly unsupported) rather than ``None``.
        The refusal keeps the point it was asked about and names the rebuild as
        the available alternative.
        """
        reason = (
            "PostgreSQL has no column-position clause: RENAME COLUMN and "
            "SET DATA TYPE cannot change a column's ordinal position, so moving "
            "a column requires a table rebuild -- rebuild the table with the "
            "wanted column order."
        )
        reasons = {
            "table_name": "an in-place statement cannot reorder this table's columns.",
            "old_fields": "the declared columns carry no position clause an in-place "
            "statement could address.",
            "new_fields": "the requested order cannot be produced by an in-place statement.",
        }
        return replace(
            point,
            operations=False,
            alternatives=(ChangePointFallback.REBUILD,),
            reason=reason,
            property_reports=suggestion_property_reports(_PROPERTIES, (), reasons),
        )
