# src/rhosocial/activerecord/backend/impl/postgres/suggestion/dml_returning_suggestion.py
"""PostgreSQL's answer to how a write hands the affected record back.

PostgreSQL has no ``last_insert_id``: a generated key is read either out of the
written row (the immediate row answer, ``RETURNING``, 8.2+) or not at all. The
suggestion therefore never answers with an immediate scalar identity; without
the immediate row the caller either has a key it can re-read by (natural or
caller-supplied) or gets no identity back.

The answer is operation-aware. INSERT and UPDATE read the row back after the
write, by the key or the write predicate. DELETE cannot: once the row is gone a
later read finds nothing, so the follow-up must run before the write. Returning
rows from a DELETE is only possible when the engine hands them back with the
statement itself, i.e. through ``RETURNING``.

``FOLLOW_UP`` always carries a ``FollowUpReadPlan``: timing, key source and
whether the read takes a row lock. A follow-up read shares the write's
transaction, because only then does it see the version the write produced; no
weaker guarantee can promise "the row you wrote". A before-write read
additionally takes a row lock so the row it captures is the row the DELETE then
removes.

Every answer reports all six request properties. A mechanism that does return a
row honours them; a refusal (``NONE``) names the reason and, where one exists,
the ``DMLReturningFallback`` kind that would produce a result -- the words
themselves stay in the reason. A bulk follow-up read is reported as not
honoured because one read returns one row.

The mechanism is a value, not SQL: this module reads only the request and the
dialect's own version, and renders nothing.
"""

from typing import Any, Iterable, Mapping, Optional, Tuple

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLOperation,
    DMLReturningFallback,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpLock,
    FollowUpTiming,
    ObjectKind,
    ReturningColumns,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    follow_up_read,
    suggestion_property_reports,
)

#: Every attribute of :class:`DMLReturningRequest` this answer reports on.
_REQUEST_PROPERTIES = (
    "object_kind",
    "primary_key",
    "natural_key",
    "caller_key",
    "bulk",
    "operation",
)


def _reports(
    honoured: Iterable[str], reasons: Optional[Mapping[str, str]] = None
) -> Tuple[Any, ...]:
    """One report per request property, in request order."""
    return suggestion_property_reports(_REQUEST_PROPERTIES, honoured, reasons)


#: A view is not assumed writable, whatever the version can do with a table.
_NOT_WRITABLE = DMLReturningSuggestion(
    writable=False,
    mechanism=ReturningMechanism.NONE,
    result=ReturningResult.NONE,
    columns=ReturningColumns.NONE,
    scope=ReturningScope.NONE,
    alternatives=(DMLReturningFallback.WRITABLE_OBJECT,),
    reason="PostgreSQL does not assume a view is writable: write to a table instead of a view.",
    property_reports=_reports(
        (),
        {
            "object_kind": "a view is not assumed writable, whatever a table can do.",
            "primary_key": "no identity mechanism is reached because the target is a view.",
            "natural_key": "a view is refused before a key can be used for a follow-up read.",
            "caller_key": "a view is refused before a key can be used for a follow-up read.",
            "bulk": "a view is refused before batch scope is considered.",
            "operation": "the write is refused, so no operation result is produced.",
        },
    ),
)

#: A table with no way to identify the new row: writable, but nothing returns.
_NO_RETURN = DMLReturningSuggestion(
    writable=True,
    mechanism=ReturningMechanism.NONE,
    result=ReturningResult.NONE,
    columns=ReturningColumns.NONE,
    scope=ReturningScope.NONE,
    alternatives=(
        DMLReturningFallback.NEWER_VERSION,
        DMLReturningFallback.SUPPLY_KEY,
    ),
    reason=(
        "this PostgreSQL version has no RETURNING and the request supplies no "
        "key a follow-up read could use, so no identity comes back; use "
        "PostgreSQL 8.2 or later so RETURNING can hand the row back, or supply "
        "natural_key or caller_key so a follow-up read can find the row."
    ),
    property_reports=_reports(
        (),
        {
            "object_kind": "the target is a table, but no result path exists on this version.",
            "primary_key": "PostgreSQL has no last_insert_id, so the primary-key shape "
            "cannot produce an identity.",
            "natural_key": "no natural key was supplied to read the inserted row back by.",
            "caller_key": "no caller-supplied key was supplied to read the inserted row back by.",
            "bulk": "a bulk write needs every row, and no mechanism here returns any row.",
            "operation": "the INSERT has no result path, so no operation result is produced.",
        },
    ),
)


def _returning_plan(bulk: bool) -> DMLReturningSuggestion:
    """The immediate row answer: ``RETURNING`` is per row on PostgreSQL."""
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.IMMEDIATE,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        scope=ReturningScope.PER_ROW if bulk else ReturningScope.SINGLE,
        property_reports=_reports(_REQUEST_PROPERTIES),
    )


def _follow_up_plan(
    key_source: FollowUpKeySource, *, timing: FollowUpTiming, bulk: bool
) -> DMLReturningSuggestion:
    """A follow-up read is one row, keyed and timed by the write that needs it.

    Both timings share the write's transaction. A before-write read also takes
    a row lock: without it another transaction could replace the row between
    the read and the DELETE, and the captured row would not be the deleted one.
    """
    lock = FollowUpLock.ROW if timing is FollowUpTiming.BEFORE_WRITE else FollowUpLock.NONE
    honoured = tuple(name for name in _REQUEST_PROPERTIES if not (bulk and name == "bulk"))
    reasons = (
        {"bulk": "a follow-up read returns one row; a bulk write needs one read per row."}
        if bulk
        else None
    )
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.FOLLOW_UP,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        scope=ReturningScope.SINGLE,
        follow_up=follow_up_read(key_source, timing=timing, lock=lock),
        property_reports=_reports(honoured, reasons),
    )


def _insert_follow_up_key(request: DMLReturningRequest) -> Optional[FollowUpKeySource]:
    """The key an INSERT can re-read by, or nothing when it has none."""
    if request.caller_key:
        return FollowUpKeySource.PRIMARY_KEY
    if request.natural_key:
        return FollowUpKeySource.NATURAL_KEY
    return None


def _write_follow_up_key(request: DMLReturningRequest) -> FollowUpKeySource:
    """UPDATE and DELETE always know either the key or their own predicate."""
    if request.caller_key:
        return FollowUpKeySource.PRIMARY_KEY
    return FollowUpKeySource.WRITE_PREDICATE


class PostgresDMLReturningSuggestionMixin:
    """PostgreSQL's write-return plan: RETURNING, follow-up, or nothing.

    Conformance is structural, as everywhere in this dialect: the
    runtime-checkable protocol is satisfied by the method below, not by
    inheriting it. A ``Protocol`` base would put its ``__init__`` machinery in
    the dialect's MRO and leave ``PostgresDialect.__init__`` unrun.
    """

    def suggest_dml_returning(self, request: DMLReturningRequest) -> DMLReturningSuggestion:
        """Answer how the caller obtains the written record or its identity."""
        if request.object_kind is ObjectKind.VIEW:
            return _NOT_WRITABLE

        if request.operation is DMLOperation.INSERT:
            # PostgreSQL 8.2+ hands every inserted row back through RETURNING.
            # There is no last_insert_id to fall back on, so the primary-key
            # shape does not decide anything here.
            if self.supports_returning_insert():
                return _returning_plan(request.bulk)
            key_source = _insert_follow_up_key(request)
            if key_source is not None:
                return _follow_up_plan(
                    key_source, timing=FollowUpTiming.AFTER_WRITE, bulk=request.bulk
                )
            return _NO_RETURN

        if request.operation is DMLOperation.UPDATE:
            if self.supports_returning_update():
                return _returning_plan(request.bulk)
            # The updated row exists; read it back after the write.
            return _follow_up_plan(
                _write_follow_up_key(request), timing=FollowUpTiming.AFTER_WRITE, bulk=request.bulk
            )

        if self.supports_returning_delete():
            return _returning_plan(request.bulk)
        # A deleted row cannot be read afterwards; capture it first.
        return _follow_up_plan(
            _write_follow_up_key(request), timing=FollowUpTiming.BEFORE_WRITE, bulk=request.bulk
        )


__all__ = ["PostgresDMLReturningSuggestionMixin"]
