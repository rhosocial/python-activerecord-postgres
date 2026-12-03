# src/rhosocial/activerecord/backend/impl/postgres/suggestion/dml_returning_suggestion.py
"""PostgreSQL's answer to how a write hands the affected record back.

PostgreSQL has no ``last_insert_id``: a generated key is read either out of the
written row (``RETURNING``, 8.2+) or not at all. The suggestion therefore never
answers with ``LAST_INSERT_ID``; without ``RETURNING`` the caller either has a
key it can re-read by (natural or caller-supplied) or gets no identity back.

The answer is operation-aware. INSERT and UPDATE read the row back after the
write, by the key or the write predicate. DELETE cannot: once the row is gone a
later read finds nothing, so the follow-up must run before the write. Returning
rows from a DELETE is only possible when the engine hands them back with the
statement itself, i.e. through ``RETURNING``.

``FOLLOW_UP`` always carries a ``FollowUpReadPlan``: timing, key source, column
scope and the consistency the read needs. An after-write read only needs the
same session (PostgreSQL sees its own writes there); a before-write read must
share the transaction so the row is still visible.

The mechanism is a value, not SQL: this module reads only the request and the
dialect's own version, and renders nothing.
"""

from typing import Optional

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLOperation,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpTiming,
    ObjectKind,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
    follow_up_read,
)

#: A view is not assumed writable, whatever the version can do with a table.
_NOT_WRITABLE = DMLReturningSuggestion(
    writable=False,
    mechanism=ReturningMechanism.NONE,
    result=ReturningResult.NONE,
    columns=ReturningColumns.NONE,
    value_type=ReturningValueType.NONE,
    scope=ReturningScope.NONE,
    consistency=ReturningConsistency.NONE,
)

#: A table with no way to identify the new row: writable, but nothing returns.
_NO_RETURN = DMLReturningSuggestion(
    writable=True,
    mechanism=ReturningMechanism.NONE,
    result=ReturningResult.NONE,
    columns=ReturningColumns.NONE,
    value_type=ReturningValueType.NONE,
    scope=ReturningScope.NONE,
    consistency=ReturningConsistency.NONE,
)


def _returning_plan(bulk: bool) -> DMLReturningSuggestion:
    """``RETURNING`` is per row on PostgreSQL, so a bulk write answers every row."""
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.RETURNING,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.PER_ROW if bulk else ReturningScope.SINGLE,
        consistency=ReturningConsistency.NONE,
    )


def _follow_up_plan(
    key_source: FollowUpKeySource, *, timing: FollowUpTiming
) -> DMLReturningSuggestion:
    """A follow-up read is one row, keyed and timed by the write that needs it."""
    consistency = (
        ReturningConsistency.SAME_TRANSACTION
        if timing is FollowUpTiming.BEFORE_WRITE
        else ReturningConsistency.SAME_SESSION
    )
    return DMLReturningSuggestion(
        writable=True,
        mechanism=ReturningMechanism.FOLLOW_UP,
        result=ReturningResult.ROW,
        columns=ReturningColumns.ANY,
        value_type=ReturningValueType.ANY,
        scope=ReturningScope.SINGLE,
        consistency=consistency,
        follow_up=follow_up_read(key_source, timing=timing, consistency=consistency),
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
                return _follow_up_plan(key_source, timing=FollowUpTiming.AFTER_WRITE)
            return _NO_RETURN

        if request.operation is DMLOperation.UPDATE:
            if self.supports_returning_update():
                return _returning_plan(request.bulk)
            # The updated row exists; read it back after the write.
            return _follow_up_plan(_write_follow_up_key(request), timing=FollowUpTiming.AFTER_WRITE)

        if self.supports_returning_delete():
            return _returning_plan(request.bulk)
        # A deleted row cannot be read afterwards; capture it first.
        return _follow_up_plan(_write_follow_up_key(request), timing=FollowUpTiming.BEFORE_WRITE)


__all__ = ["PostgresDMLReturningSuggestionMixin"]
