# src/rhosocial/activerecord/backend/impl/postgres/suggestion/explain_format_suggestion.py
"""PostgreSQL's recommended EXPLAIN output format.

PostgreSQL spells the format as ``EXPLAIN (FORMAT JSON) <statement>``. The
option list and its ``FORMAT`` clause were introduced in PostgreSQL 9.0; older
servers only accept the bare ``EXPLAIN [ANALYZE] [VERBOSE] statement`` form.
Every server this backend supports is at or above the 9.6 adaptation fallback,
so the version gate is below the supported floor and needs no branch here.

JSON is the recommendation because a plan is a nested structure: the JSON form
preserves that shape, while the TEXT form flattens it into indented lines that
a caller has to re-parse. The dialect's per-format capability switch
(``supports_explain_format_json``) answers True, so ``ExplainOptions.resolve``
accepts the recommendation and renders ``FORMAT JSON``.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ExplainFormatSuggestion,
)

__all__ = ["PostgresExplainFormatSuggestionMixin"]


class PostgresExplainFormatSuggestionMixin:
    """Recommend PostgreSQL's structured EXPLAIN output."""

    def suggest_explain_format(self) -> ExplainFormatSuggestion:
        """Return JSON as the preferred ``EXPLAIN`` format.

        The format has existed since PostgreSQL 9.0 and this backend's oldest
        supported server (9.6) already has it, so the answer is unconditional.
        """
        return ExplainFormatSuggestion(
            format="JSON",
            reason=(
                "EXPLAIN (FORMAT JSON) has existed since PostgreSQL 9.0, below "
                "this backend's supported floor; the plan's nested structure "
                "survives the round trip instead of being flattened into text."
            ),
        )
