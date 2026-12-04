# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_dml_returning_suggestion.py
"""PostgreSQL's write-return plan, exercised on a real dialect.

No server is needed: the suggestion reads only the version and the frozen
request. The cases pin the facts that separate PostgreSQL from the
``last_insert_id`` backends -- there is no identity shortcut here, a pre-8.2
server can only re-read by a key the caller already knows, and a DELETE has to
be read before it runs because the row disappears afterwards.
"""

import pytest

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLOperation,
    DMLReturningRequest,
    DMLReturningSuggestion,
    FollowUpKeySource,
    FollowUpLock,
    FollowUpTiming,
    ObjectKind,
    PrimaryKeyShape,
    ReturningColumns,
    ReturningConsistency,
    ReturningMechanism,
    ReturningResult,
    ReturningScope,
    ReturningValueType,
)
from rhosocial.activerecord.backend.suggestion.protocols import (
    DMLReturningSuggestionSupport,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect

_SUGGESTION_MODULE = "rhosocial.activerecord.backend.impl.postgres.suggestion"

# PostgreSQL grew RETURNING in 8.2; the values on either side of the
# boundary are the version matrix this backend owns.
_PRE_RETURNING = (8, 1, 0)
_WITH_RETURNING = (8, 2, 0)

_INT_GENERATED = PrimaryKeyShape(columns=("id",), integer=True, database_generated=True)
_STRING_KEY = PrimaryKeyShape(columns=("code",), integer=False, database_generated=False)
_COMPOSITE_INT = PrimaryKeyShape(columns=("tenant_id", "id"), integer=True, database_generated=True)

_PK_SHAPES = [
    pytest.param(_INT_GENERATED, id="single-integer-generated"),
    pytest.param(_STRING_KEY, id="single-string"),
    pytest.param(_COMPOSITE_INT, id="composite-integer"),
    pytest.param(None, id="keyless"),
]

_OPERATIONS = [
    pytest.param(DMLOperation.INSERT, id="insert"),
    pytest.param(DMLOperation.UPDATE, id="update"),
    pytest.param(DMLOperation.DELETE, id="delete"),
]


def _dialect(version):
    return PostgresDialect(version=version)


def _request(
    object_kind=ObjectKind.TABLE,
    primary_key=_INT_GENERATED,
    natural_key=False,
    caller_key=False,
    bulk=False,
    operation=DMLOperation.INSERT,
):
    return DMLReturningRequest(
        object_kind=object_kind,
        primary_key=primary_key,
        natural_key=natural_key,
        caller_key=caller_key,
        bulk=bulk,
        operation=operation,
    )


def _suggest(version, **kwargs):
    return _dialect(version).suggest_dml_returning(_request(**kwargs))


def _assert_follow_up(plan, *, timing, key_source, consistency, lock):
    """A follow-up answer is executable: the recipe matches the top-level value."""
    assert plan.mechanism is ReturningMechanism.FOLLOW_UP
    assert plan.result is ReturningResult.ROW
    assert plan.columns is ReturningColumns.ANY
    assert plan.value_type is ReturningValueType.ANY
    assert plan.scope is ReturningScope.SINGLE
    assert plan.consistency is consistency

    assert plan.follow_up is not None
    assert plan.follow_up.timing is timing
    assert plan.follow_up.key_source is key_source
    assert plan.follow_up.columns is ReturningColumns.ANY
    assert plan.follow_up.scope is ReturningScope.SINGLE
    assert plan.follow_up.consistency is consistency
    assert plan.follow_up.lock is lock


# ---------------------------------------------------------------------------
# Protocol and module identity
# ---------------------------------------------------------------------------


def test_the_dialect_answers_the_suggestion_protocol():
    """Structural conformance is the dialect's rule; no Protocol base is used."""
    dialect = _dialect(_WITH_RETURNING)
    assert isinstance(dialect, DMLReturningSuggestionSupport)
    assert isinstance(dialect.suggest_dml_returning(_request()), DMLReturningSuggestion)
    assert dialect.suggest_dml_returning.__module__ == (
        _SUGGESTION_MODULE + ".dml_returning_suggestion"
    )
    assert dialect.suggest_dml_returning.__module__.startswith(_SUGGESTION_MODULE + ".")


def test_the_mixin_lives_in_this_backends_suggestion_namespace():
    from rhosocial.activerecord.backend.impl.postgres.suggestion import (
        PostgresDMLReturningSuggestionMixin,
    )

    assert (
        PostgresDMLReturningSuggestionMixin.suggest_dml_returning.__module__
        == _SUGGESTION_MODULE + ".dml_returning_suggestion"
    )


# ---------------------------------------------------------------------------
# Views
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("version", [_PRE_RETURNING, _WITH_RETURNING])
@pytest.mark.parametrize("operation", _OPERATIONS)
def test_a_view_is_never_writable(version, operation):
    """A view is refused before any mechanism is considered, on every operation."""
    plan = _suggest(version, object_kind=ObjectKind.VIEW, natural_key=True, operation=operation)

    assert plan.writable is False
    assert plan.mechanism is ReturningMechanism.NONE
    assert plan.result is ReturningResult.NONE
    assert plan.columns is ReturningColumns.NONE
    assert plan.value_type is ReturningValueType.NONE
    assert plan.scope is ReturningScope.NONE
    assert plan.consistency is ReturningConsistency.NONE
    assert plan.follow_up is None


# ---------------------------------------------------------------------------
# RETURNING (8.2+), per operation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("operation", _OPERATIONS)
def test_returning_answers_a_single_write_with_the_whole_row(operation):
    plan = _suggest(_WITH_RETURNING, operation=operation)

    assert plan.writable is True
    assert plan.mechanism is ReturningMechanism.RETURNING
    assert plan.result is ReturningResult.ROW
    assert plan.columns is ReturningColumns.ANY
    assert plan.value_type is ReturningValueType.ANY
    assert plan.scope is ReturningScope.SINGLE
    assert plan.consistency is ReturningConsistency.NONE
    assert plan.follow_up is None


@pytest.mark.parametrize("operation", _OPERATIONS)
def test_returning_answers_every_row_of_a_bulk_write(operation):
    plan = _suggest(_WITH_RETURNING, bulk=True, operation=operation)

    assert plan.mechanism is ReturningMechanism.RETURNING
    assert plan.scope is ReturningScope.PER_ROW
    assert plan.consistency is ReturningConsistency.NONE
    assert plan.follow_up is None


@pytest.mark.parametrize("operation", _OPERATIONS)
@pytest.mark.parametrize("primary_key", _PK_SHAPES)
@pytest.mark.parametrize("natural_key", [False, True])
@pytest.mark.parametrize("caller_key", [False, True])
def test_returning_does_not_depend_on_the_primary_key_or_the_known_key(
    operation, primary_key, natural_key, caller_key
):
    """RETURNING is the answer whenever the version has it, key or no key."""
    plan = _suggest(
        _WITH_RETURNING,
        primary_key=primary_key,
        natural_key=natural_key,
        caller_key=caller_key,
        operation=operation,
    )

    assert plan.mechanism is ReturningMechanism.RETURNING
    assert plan.result is ReturningResult.ROW
    assert plan.scope is ReturningScope.SINGLE
    assert plan.follow_up is None


# ---------------------------------------------------------------------------
# Pre-8.2 INSERT: no RETURNING, no last_insert_id
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("primary_key", _PK_SHAPES)
def test_a_table_without_a_known_key_returns_nothing_on_old_servers(primary_key):
    """There is no last_insert_id on PostgreSQL, even for a generated integer key.

    A single integer identity is exactly the shape that would qualify for
    ``LAST_INSERT_ID`` elsewhere; here the only honest answer is "writable, but
    no identity comes back".
    """
    plan = _suggest(_PRE_RETURNING, primary_key=primary_key)

    assert plan.writable is True
    assert plan.mechanism is ReturningMechanism.NONE
    assert plan.result is ReturningResult.NONE
    assert plan.columns is ReturningColumns.NONE
    assert plan.value_type is ReturningValueType.NONE
    assert plan.scope is ReturningScope.NONE
    assert plan.consistency is ReturningConsistency.NONE
    assert plan.follow_up is None


@pytest.mark.parametrize("primary_key", _PK_SHAPES)
@pytest.mark.parametrize(
    "key_kind,expected_key_source",
    [
        pytest.param({"natural_key": True}, FollowUpKeySource.NATURAL_KEY, id="natural-key"),
        pytest.param({"caller_key": True}, FollowUpKeySource.PRIMARY_KEY, id="caller-key"),
        pytest.param(
            {"natural_key": True, "caller_key": True},
            FollowUpKeySource.PRIMARY_KEY,
            id="both",
        ),
    ],
)
def test_a_known_key_makes_an_insert_follow_up_possible_on_old_servers(
    primary_key, key_kind, expected_key_source
):
    """A key the caller knows reads the inserted row back after the write."""
    plan = _suggest(_PRE_RETURNING, primary_key=primary_key, **key_kind)

    _assert_follow_up(
        plan,
        timing=FollowUpTiming.AFTER_WRITE,
        key_source=expected_key_source,
        consistency=ReturningConsistency.SAME_TRANSACTION,
        lock=FollowUpLock.NONE,
    )


def test_insert_follow_up_keeps_the_single_scope_for_a_bulk_write():
    """A bulk follow-up is not promised here; the caller must split or refuse."""
    plan = _suggest(_PRE_RETURNING, natural_key=True, bulk=True)

    _assert_follow_up(
        plan,
        timing=FollowUpTiming.AFTER_WRITE,
        key_source=FollowUpKeySource.NATURAL_KEY,
        consistency=ReturningConsistency.SAME_TRANSACTION,
        lock=FollowUpLock.NONE,
    )
    assert plan.scope is ReturningScope.SINGLE
    assert plan.follow_up.scope is ReturningScope.SINGLE


def test_a_bulk_insert_without_a_known_key_returns_nothing_on_old_servers():
    plan = _suggest(_PRE_RETURNING, bulk=True)

    assert plan.writable is True
    assert plan.mechanism is ReturningMechanism.NONE
    assert plan.result is ReturningResult.NONE
    assert plan.scope is ReturningScope.NONE
    assert plan.follow_up is None


# ---------------------------------------------------------------------------
# Pre-8.2 UPDATE and DELETE: read after the update, before the delete
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("primary_key", _PK_SHAPES)
@pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])
@pytest.mark.parametrize(
    "caller_key,expected_key_source",
    [
        pytest.param(True, FollowUpKeySource.PRIMARY_KEY, id="caller-key"),
        pytest.param(False, FollowUpKeySource.WRITE_PREDICATE, id="predicate"),
    ],
)
def test_an_update_reads_the_row_back_after_the_write(
    primary_key, bulk, caller_key, expected_key_source
):
    plan = _suggest(
        _PRE_RETURNING,
        primary_key=primary_key,
        caller_key=caller_key,
        natural_key=True,
        bulk=bulk,
        operation=DMLOperation.UPDATE,
    )

    _assert_follow_up(
        plan,
        timing=FollowUpTiming.AFTER_WRITE,
        key_source=expected_key_source,
        consistency=ReturningConsistency.SAME_TRANSACTION,
        lock=FollowUpLock.NONE,
    )
    assert plan.scope is ReturningScope.SINGLE


@pytest.mark.parametrize("primary_key", _PK_SHAPES)
@pytest.mark.parametrize("bulk", [False, True], ids=["single", "bulk"])
@pytest.mark.parametrize(
    "caller_key,expected_key_source",
    [
        pytest.param(True, FollowUpKeySource.PRIMARY_KEY, id="caller-key"),
        pytest.param(False, FollowUpKeySource.WRITE_PREDICATE, id="predicate"),
    ],
)
def test_a_delete_reads_the_row_before_it_disappears(
    primary_key, bulk, caller_key, expected_key_source
):
    """Once the row is deleted a later read finds nothing, so it must run first."""
    plan = _suggest(
        _PRE_RETURNING,
        primary_key=primary_key,
        caller_key=caller_key,
        natural_key=True,
        bulk=bulk,
        operation=DMLOperation.DELETE,
    )

    _assert_follow_up(
        plan,
        timing=FollowUpTiming.BEFORE_WRITE,
        key_source=expected_key_source,
        consistency=ReturningConsistency.SAME_TRANSACTION,
        lock=FollowUpLock.ROW,
    )
    assert plan.scope is ReturningScope.SINGLE


# ---------------------------------------------------------------------------
# Version boundary
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("operation", _OPERATIONS)
@pytest.mark.parametrize(
    "version,has_returning",
    [
        pytest.param((8, 1, 0), False, id="8.1"),
        pytest.param((8, 2, 0), True, id="8.2"),
        pytest.param((16, 0, 0), True, id="16.0"),
    ],
)
def test_the_version_decides_whether_returning_exists(version, has_returning, operation):
    """8.2 is the boundary: below it a keyless write has no immediate return path."""
    plan = _suggest(version, operation=operation)

    if has_returning:
        assert plan.mechanism is ReturningMechanism.RETURNING
        assert plan.scope is ReturningScope.SINGLE
        assert plan.follow_up is None
        return

    if operation is DMLOperation.INSERT:
        # No key to read back by: a keyless INSERT gets nothing.
        assert plan.mechanism is ReturningMechanism.NONE
        assert plan.scope is ReturningScope.NONE
        assert plan.follow_up is None
    else:
        # UPDATE and DELETE still have the write predicate to read by.
        assert plan.mechanism is ReturningMechanism.FOLLOW_UP


# ---------------------------------------------------------------------------
# Property reports: all six request attributes, and what a refusal explains
# ---------------------------------------------------------------------------

_REQUEST_PROPERTY_ORDER = [
    "object_kind",
    "primary_key",
    "natural_key",
    "caller_key",
    "bulk",
    "operation",
]


def test_every_answer_reports_all_six_request_properties():
    answers = [
        _suggest(_WITH_RETURNING),
        _suggest(_WITH_RETURNING, bulk=True, operation=DMLOperation.DELETE),
        _suggest(_PRE_RETURNING, natural_key=True),
        _suggest(_PRE_RETURNING, caller_key=True, operation=DMLOperation.UPDATE),
        _suggest(_PRE_RETURNING),
        _suggest(_PRE_RETURNING, object_kind=ObjectKind.VIEW, operation=DMLOperation.UPDATE),
    ]
    for plan in answers:
        assert [report.name for report in plan.property_reports] == _REQUEST_PROPERTY_ORDER


def test_a_none_mechanism_names_the_reason_and_the_available_alternative():
    """A view and a keyless old-server INSERT are refusals, not silent answers."""
    view = _suggest(_WITH_RETURNING, object_kind=ObjectKind.VIEW)
    assert view.mechanism is ReturningMechanism.NONE
    assert view.reason
    assert view.alternatives == ("write to a table instead of a view",)
    assert all(report.honoured is False for report in view.property_reports)

    keyless = _suggest(_PRE_RETURNING)
    assert keyless.mechanism is ReturningMechanism.NONE
    assert keyless.reason
    assert keyless.alternatives
    assert all(report.honoured is False for report in keyless.property_reports)


def test_returning_honours_every_request_property():
    plan = _suggest(_WITH_RETURNING, bulk=True)
    assert plan.mechanism is ReturningMechanism.RETURNING
    assert all(report.honoured for report in plan.property_reports)


def test_a_single_follow_up_honours_every_request_property():
    plan = _suggest(_PRE_RETURNING, natural_key=True)
    assert plan.mechanism is ReturningMechanism.FOLLOW_UP
    assert all(report.honoured for report in plan.property_reports)


def test_a_bulk_follow_up_reports_the_row_scope_it_cannot_meet():
    """One follow-up read returns one row, so a bulk write is not honoured."""
    plan = _suggest(_PRE_RETURNING, natural_key=True, bulk=True)
    assert plan.mechanism is ReturningMechanism.FOLLOW_UP

    reports = {report.name: report for report in plan.property_reports}
    assert reports["bulk"].honoured is False
    assert reports["bulk"].reason
    assert all(report.honoured for name, report in reports.items() if name != "bulk")
