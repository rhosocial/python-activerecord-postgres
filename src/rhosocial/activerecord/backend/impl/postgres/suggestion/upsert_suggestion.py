# src/rhosocial/activerecord/backend/impl/postgres/suggestion/upsert_suggestion.py
"""PostgreSQL's upsert answer.

PostgreSQL gained ``ON CONFLICT`` in 9.5. The clause names the uniqueness
that fires it -- an inference specification or a constraint name -- and can
either do nothing or update the proposed row, with a WHERE on the update
branch. Naming the target is optional only for ``DO NOTHING``: ``DO UPDATE``
without one is not expressible, so asking for it here is refused rather than
spelled as an implicit clause the server would reject.

The version gate is the dialect's own ``supports_upsert``; the request never
carries a version. A view is refused whatever the version can do with a table
-- write to a table instead.
"""

from ....suggestion import (
    ConflictAction,
    ObjectKind,
    SuggestionAnswerStatus,
    UpsertFallback,
    UpsertMechanism,
    UpsertRequest,
    UpsertSuggestion,
    UpsertTargetMode,
)

_NOT_WRITABLE = UpsertSuggestion(
    status=SuggestionAnswerStatus.REFUSED,
    alternatives=(UpsertFallback.WRITABLE_OBJECT,),
    reason="a view is not assumed writable: write to a table instead of a view",
)

_NO_TARGET_FOR_UPDATE = UpsertSuggestion(
    status=SuggestionAnswerStatus.REFUSED,
    reason=(
        "PostgreSQL's ON CONFLICT DO UPDATE requires an inference specification "
        "or a constraint name; without a target only DO NOTHING is expressible"
    ),
)


class PostgresUpsertSuggestionMixin:
    """Suggest PostgreSQL's ON CONFLICT plan for the configured version."""

    def suggest_upsert(self, request: UpsertRequest) -> UpsertSuggestion:
        if request.object_kind is ObjectKind.VIEW:
            return _NOT_WRITABLE
        if not self.supports_upsert():
            return UpsertSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                alternatives=(UpsertFallback.NEWER_VERSION,),
                reason="PostgreSQL gained the ON CONFLICT clause in 9.5",
            )
        if request.action is ConflictAction.DO_UPDATE and not (
            request.target or request.constraint
        ):
            return _NO_TARGET_FOR_UPDATE
        target_mode = (
            UpsertTargetMode.EXPLICIT
            if request.target or request.constraint
            else UpsertTargetMode.IMPLICIT
        )
        return UpsertSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            mechanism=UpsertMechanism.CONFLICT_CLAUSE,
            target_mode=target_mode,
        )


__all__ = ["PostgresUpsertSuggestionMixin"]
