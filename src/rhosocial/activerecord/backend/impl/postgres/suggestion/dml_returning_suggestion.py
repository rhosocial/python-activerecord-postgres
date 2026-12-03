# src/rhosocial/activerecord/backend/impl/postgres/suggestion/dml_returning_suggestion.py
"""PostgreSQL's answer to how an INSERT hands the new record back.

PostgreSQL has no ``last_insert_id``: a generated key is read either out of the
inserted row (``RETURNING``, 8.2+) or not at all. The suggestion therefore
never answers with ``LAST_INSERT_ID``; without ``RETURNING`` the caller either
has a key it can re-read by (natural or caller-supplied) or gets no identity
back. ``FOLLOW_UP`` is a same-transaction read: the insert is visible to the
reading statement inside the transaction that wrote it.

The mechanism is a value, not SQL: this module reads only the request and the
dialect's own version, and renders nothing.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLReturningRequest,
    DMLReturningSuggestion,
    ObjectKind,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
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

#: ``INSERT ... RETURNING`` is per row on PostgreSQL, so a bulk insert gets a
#: row back for every row it wrote.
_RETURNING_SINGLE = DMLReturningSuggestion(
    writable=True,
    mechanism=ReturningMechanism.RETURNING,
    result=ReturningResult.ROW,
    columns=ReturningColumns.ANY,
    value_type=ReturningValueType.ANY,
    scope=ReturningScope.SINGLE,
    consistency=ReturningConsistency.NONE,
)
_RETURNING_BULK = DMLReturningSuggestion(
    writable=True,
    mechanism=ReturningMechanism.RETURNING,
    result=ReturningResult.ROW,
    columns=ReturningColumns.ANY,
    value_type=ReturningValueType.ANY,
    scope=ReturningScope.PER_ROW,
    consistency=ReturningConsistency.NONE,
)

#: Without ``RETURNING`` (pre-8.2), a key the caller knows is the re-read path.
#: The write and the re-read share one explicit transaction.
_FOLLOW_UP = DMLReturningSuggestion(
    writable=True,
    mechanism=ReturningMechanism.FOLLOW_UP,
    result=ReturningResult.ROW,
    columns=ReturningColumns.ANY,
    value_type=ReturningValueType.ANY,
    scope=ReturningScope.SINGLE,
    consistency=ReturningConsistency.SAME_TRANSACTION,
)


class PostgresDMLReturningSuggestionMixin:
    """PostgreSQL's insert-return plan: RETURNING, follow-up, or nothing.

    Conformance is structural, as everywhere in this dialect: the
    runtime-checkable protocol is satisfied by the method below, not by
    inheriting it. A ``Protocol`` base would put its ``__init__`` machinery in
    the dialect's MRO and leave ``PostgresDialect.__init__`` unrun.
    """

    def suggest_dml_returning(self, request: DMLReturningRequest) -> DMLReturningSuggestion:
        """Answer how the caller obtains the new record or its identity."""
        if request.object_kind is ObjectKind.VIEW:
            return _NOT_WRITABLE

        # PostgreSQL 8.2+ hands every inserted row back through RETURNING.
        # There is no last_insert_id to fall back on, so the primary-key shape
        # does not decide anything here.
        if self.supports_returning_insert():
            return _RETURNING_BULK if request.bulk else _RETURNING_SINGLE

        if request.natural_key or request.caller_key:
            return _FOLLOW_UP

        return _NO_RETURN


__all__ = ["PostgresDMLReturningSuggestionMixin"]
