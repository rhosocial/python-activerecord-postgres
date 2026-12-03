# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_dml_returning_suggestion.py
"""PostgreSQL's insert-return plan, exercised on a real dialect.

No server is needed: the suggestion reads only the version and the frozen
request. The cases pin the two facts that separate PostgreSQL from the
``last_insert_id`` backends -- there is no identity shortcut here, and a pre-8.2
server can only re-read by a key the caller already knows.
"""

import pytest

from rhosocial.activerecord.backend.suggestion.definitions import (
    DMLReturningRequest,
    DMLReturningSuggestion,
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

# PostgreSQL grew RETURNING for INSERT in 8.2; the values on either side of the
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


def _dialect(version):
    return PostgresDialect(version=version)


def _request(
    object_kind=ObjectKind.TABLE,
    primary_key=_INT_GENERATED,
    natural_key=False,
    caller_key=False,
    bulk=False,
):
    return DMLReturningRequest(
        object_kind=object_kind,
        primary_key=primary_key,
        natural_key=natural_key,
        caller_key=caller_key,
        bulk=bulk,
    )


def _suggest(version, **kwargs):
    return _dialect(version).suggest_dml_returning(_request(**kwargs))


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
def test_a_view_is_never_writable(version):
    """A view is refused before any mechanism is considered, on every version."""
    plan = _suggest(version, object_kind=ObjectKind.VIEW, natural_key=True)

    assert plan.writable is False
    assert plan.mechanism is ReturningMechanism.NONE
    assert plan.result is ReturningResult.NONE
    assert plan.columns is ReturningColumns.NONE
    assert plan.value_type is ReturningValueType.NONE
    assert plan.scope is ReturningScope.NONE
    assert plan.consistency is ReturningConsistency.NONE


# ---------------------------------------------------------------------------
# RETURNING (8.2+)
# ---------------------------------------------------------------------------


def test_returning_answers_a_single_insert_with_the_whole_row():
    plan = _suggest(_WITH_RETURNING)

    assert plan.writable is True
    assert plan.mechanism is ReturningMechanism.RETURNING
    assert plan.result is ReturningResult.ROW
    assert plan.columns is ReturningColumns.ANY
    assert plan.value_type is ReturningValueType.ANY
    assert plan.scope is ReturningScope.SINGLE
    assert plan.consistency is ReturningConsistency.NONE


def test_returning_answers_every_row_of_a_bulk_insert():
    plan = _suggest(_WITH_RETURNING, bulk=True)

    assert plan.mechanism is ReturningMechanism.RETURNING
    assert plan.scope is ReturningScope.PER_ROW
    assert plan.consistency is ReturningConsistency.NONE


@pytest.mark.parametrize("primary_key", _PK_SHAPES)
@pytest.mark.parametrize("natural_key", [False, True])
@pytest.mark.parametrize("caller_key", [False, True])
def test_returning_does_not_depend_on_the_primary_key_or_the_known_key(
    primary_key, natural_key, caller_key
):
    """RETURNING is the answer whenever the version has it, key or no key."""
    plan = _suggest(
        _WITH_RETURNING,
        primary_key=primary_key,
        natural_key=natural_key,
        caller_key=caller_key,
    )

    assert plan.mechanism is ReturningMechanism.RETURNING
    assert plan.result is ReturningResult.ROW
    assert plan.scope is ReturningScope.SINGLE


# ---------------------------------------------------------------------------
# Pre-8.2: no RETURNING, and no last_insert_id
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


@pytest.mark.parametrize("primary_key", _PK_SHAPES)
@pytest.mark.parametrize(
    "key_kind",
    [
        pytest.param({"natural_key": True}, id="natural-key"),
        pytest.param({"caller_key": True}, id="caller-key"),
        pytest.param({"natural_key": True, "caller_key": True}, id="both"),
    ],
)
def test_a_known_key_makes_follow_up_possible_on_old_servers(primary_key, key_kind):
    """A key the caller knows is enough to re-read the row in the same transaction."""
    plan = _suggest(_PRE_RETURNING, primary_key=primary_key, **key_kind)

    assert plan.writable is True
    assert plan.mechanism is ReturningMechanism.FOLLOW_UP
    assert plan.result is ReturningResult.ROW
    assert plan.columns is ReturningColumns.ANY
    assert plan.value_type is ReturningValueType.ANY
    assert plan.scope is ReturningScope.SINGLE
    assert plan.consistency is ReturningConsistency.SAME_TRANSACTION


def test_follow_up_keeps_the_single_scope_for_a_bulk_insert():
    """A bulk follow-up is not promised here; the caller must split or refuse."""
    plan = _suggest(_PRE_RETURNING, natural_key=True, bulk=True)

    assert plan.mechanism is ReturningMechanism.FOLLOW_UP
    assert plan.scope is ReturningScope.SINGLE
    assert plan.consistency is ReturningConsistency.SAME_TRANSACTION


def test_a_bulk_insert_without_a_known_key_returns_nothing_on_old_servers():
    plan = _suggest(_PRE_RETURNING, bulk=True)

    assert plan.writable is True
    assert plan.mechanism is ReturningMechanism.NONE
    assert plan.result is ReturningResult.NONE
    assert plan.scope is ReturningScope.NONE


# ---------------------------------------------------------------------------
# Version boundary
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "version,mechanism",
    [
        pytest.param((8, 1, 0), ReturningMechanism.NONE, id="8.1"),
        pytest.param((8, 2, 0), ReturningMechanism.RETURNING, id="8.2"),
        pytest.param((16, 0, 0), ReturningMechanism.RETURNING, id="16.0"),
    ],
)
def test_the_version_decides_whether_returning_exists(version, mechanism):
    """8.2 is the boundary: below it a keyless table has no return path."""
    plan = _suggest(version)

    assert plan.mechanism is mechanism
    if mechanism is ReturningMechanism.RETURNING:
        assert plan.scope is ReturningScope.SINGLE
    else:
        assert plan.scope is ReturningScope.NONE
