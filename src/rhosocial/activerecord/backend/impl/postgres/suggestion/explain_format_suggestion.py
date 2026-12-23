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

A caller's preference is honoured when this dialect advertises it; a strict
preference for a format PostgreSQL cannot render is refused with the formats it
can render as alternatives, and a lenient one downgrades to JSON while the
``format`` property report records that the preference was not honoured.
"""

from typing import Tuple

from rhosocial.activerecord.backend.expression.statements import ExplainFormat
from rhosocial.activerecord.backend.suggestion.definitions import (
    ExplainFormatRequest,
    ExplainFormatSuggestion,
    ExplainProperty,
    SuggestionAnswerStatus,
    SuggestionValueState,
    suggestion_property_reports,
)

__all__ = ["PostgresExplainFormatSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_REQUEST = ExplainFormatRequest()

#: The recommendation when the caller names nothing (or a lenient preference
#: this dialect cannot honour).
_DEFAULT_FORMAT = ExplainFormat.JSON

_DEFAULT_REASON = (
    "EXPLAIN (FORMAT JSON) has existed since PostgreSQL 9.0, below this "
    "backend's supported floor; the plan's nested structure survives the "
    "round trip instead of being flattened into text."
)


class PostgresExplainFormatSuggestionMixin:
    """Recommend PostgreSQL's structured EXPLAIN output."""

    def _explain_format_supported(self, fmt: ExplainFormat) -> bool:
        """The capability switch that answers for one EXPLAIN format."""
        if fmt is ExplainFormat.TEXT:
            return self.supports_explain_format_text()
        if fmt is ExplainFormat.JSON:
            return self.supports_explain_format_json()
        if fmt is ExplainFormat.XML:
            return self.supports_explain_format_xml()
        if fmt is ExplainFormat.YAML:
            return self.supports_explain_format_yaml()
        if fmt is ExplainFormat.TREE:
            return self.supports_explain_format_tree()
        if fmt is ExplainFormat.TRADITIONAL:
            return self.supports_explain_format_traditional()
        return False

    def _explain_formats(self) -> Tuple[ExplainFormat, ...]:
        """The formats this dialect's capability switches advertise."""
        return tuple(fmt for fmt in ExplainFormat if self._explain_format_supported(fmt))

    def suggest_explain_format(
        self, request: ExplainFormatRequest = _DEFAULT_REQUEST
    ) -> ExplainFormatSuggestion:
        """Answer the EXPLAIN-format question for *request*.

        JSON is recommended by default. A preferred format is honoured when the
        dialect advertises it; an unavailable preference is refused under
        ``strict`` and otherwise downgraded to JSON with the ``format`` property
        report saying it was not honoured.
        """
        supported = self._explain_formats()
        preferred = request.preferred
        honoured_format = preferred is None or preferred in supported
        chosen = preferred if preferred is not None and honoured_format else _DEFAULT_FORMAT

        honoured = []
        reasons = {}
        if preferred is None or honoured_format:
            honoured.append(ExplainProperty.FORMAT.value)
        elif request.strict:
            reasons[ExplainProperty.FORMAT.value] = (
                f"PostgreSQL cannot render {preferred.value} EXPLAIN output"
            )
        else:
            reasons[ExplainProperty.FORMAT.value] = (
                f"PostgreSQL cannot render {preferred.value} EXPLAIN output; "
                f"{chosen.value} is used instead"
            )
        if request.analyze:
            honoured.extend((ExplainProperty.ANALYZE.value, ExplainProperty.ACTUAL_PLAN.value))
        else:
            reasons[ExplainProperty.ANALYZE.value] = "the request asks for an estimated plan"
            reasons[ExplainProperty.ACTUAL_PLAN.value] = "the request asks for an estimated plan"
        if any(table.partitioned for table in request.tables):
            honoured.append(ExplainProperty.PARTITION_PRUNING.value)
        else:
            reasons[ExplainProperty.PARTITION_PRUNING.value] = "no partitioned table was supplied"

        reports = suggestion_property_reports(
            [property_.value for property_ in request.requested],
            honoured,
            reasons,
        )

        if preferred is not None and not honoured_format and request.strict:
            return ExplainFormatSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=supported,
                reason=(
                    f"PostgreSQL cannot render {preferred.value} EXPLAIN output; "
                    f"use one of {[fmt.value for fmt in supported]!r}"
                ),
                property_reports=reports,
            )

        reason = ""
        if preferred is None:
            reason = _DEFAULT_REASON
        elif not honoured_format:
            reason = (
                f"PostgreSQL cannot render {preferred.value} EXPLAIN output; "
                f"{chosen.value} is used instead"
            )
        return ExplainFormatSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            format=chosen,
            reason=reason,
            property_reports=reports,
        )
