# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_generated_key_suggestion.py
"""PostgreSQL's generated-key answer: SERIAL, IDENTITY and sequence plans.

PostgreSQL 10 is the IDENTITY boundary; SERIAL has three integer widths and a
sequence backs any column type. A preference the dialect cannot express is a
refusal value -- never an exception and never a silent substitution.
"""

import pytest

from rhosocial.activerecord.backend.expression.types import (
    BigIntType,
    IntegerType,
    SmallIntType,
    TextType,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.types import (
    PostgresBigSerialType,
    PostgresSerialType,
    PostgresSmallSerialType,
)
from rhosocial.activerecord.backend.suggestion import (
    GeneratedKeyAction,
    GeneratedKeyOptions,
    GeneratedKeyPreference,
    GeneratedKeyProperty,
    GeneratedKeyRequest,
    GeneratedKeySuggestion,
    GeneratedMechanism,
    SuggestionAnswerStatus,
    SuggestionValueState,
)


def _request(default_type=None, preference=GeneratedKeyPreference.ANY, **kwargs):
    return GeneratedKeyRequest(
        default_type=default_type or IntegerType(),
        preference=preference,
        **kwargs,
    )


@pytest.mark.parametrize(
    ("default_type", "serial_type"),
    [
        (SmallIntType(), PostgresSmallSerialType),
        (IntegerType(), PostgresSerialType),
        (BigIntType(), PostgresBigSerialType),
    ],
)
def test_any_answers_the_serial_width_of_the_integer(default_type, serial_type):
    answer = PostgresDialect((19, 0, 0)).suggest_generated_key(
        _request(default_type=default_type)
    )
    assert isinstance(answer, GeneratedKeySuggestion)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.mechanism is GeneratedMechanism.SERIAL
    assert answer.action is GeneratedKeyAction.EMBED_IN_TYPE
    assert isinstance(answer.storage_type, serial_type)
    assert answer.clause is None


def test_a_non_integer_width_is_refused_not_raised():
    """SERIAL has three widths; anything else names a way out instead."""
    answer = PostgresDialect((19, 0, 0)).suggest_generated_key(
        _request(default_type=TextType())
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.mechanism is GeneratedMechanism.NONE
    assert answer.action is GeneratedKeyAction.UNSUPPORTED
    assert answer.alternatives
    assert GeneratedMechanism.SEQUENCE in answer.alternatives
    assert answer.reason


def test_identity_is_valued_from_postgresql_10():
    answer = PostgresDialect((10, 0, 0)).suggest_generated_key(
        _request(preference=GeneratedKeyPreference.IDENTITY)
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.mechanism is GeneratedMechanism.IDENTITY
    assert answer.action is GeneratedKeyAction.GENERATE
    assert answer.clause is not None


def test_identity_is_refused_before_postgresql_10_without_itself_as_alternative():
    answer = PostgresDialect((9, 6, 0)).suggest_generated_key(
        _request(preference=GeneratedKeyPreference.IDENTITY)
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives
    assert GeneratedMechanism.IDENTITY not in answer.alternatives
    assert GeneratedMechanism.SERIAL in answer.alternatives


def test_a_sequence_plan_consumes_the_namespace_and_owner():
    answer = PostgresDialect((19, 0, 0)).suggest_generated_key(
        _request(
            preference=GeneratedKeyPreference.SEQUENCE,
            namespace="app",
            owner="events.id",
        )
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.mechanism is GeneratedMechanism.SEQUENCE
    assert answer.action is GeneratedKeyAction.NO_ACTION
    assert answer.sequence is not None
    assert answer.sequence.create is True
    assert answer.sequence.schema == "app"
    assert answer.sequence.owned_by == "events.id"


def test_auto_increment_is_refused_with_real_alternatives():
    answer = PostgresDialect((19, 0, 0)).suggest_generated_key(
        _request(preference=GeneratedKeyPreference.AUTO_INCREMENT)
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert GeneratedMechanism.AUTO_INCREMENT not in answer.alternatives
    assert GeneratedMechanism.SERIAL in answer.alternatives
    # Every named alternative is answerable when asked for directly.
    for mechanism in answer.alternatives:
        direct = PostgresDialect((19, 0, 0)).suggest_generated_key(
            _request(preference=GeneratedKeyPreference(mechanism.value))
        )
        assert direct.status is SuggestionAnswerStatus.SATISFIED


def test_requested_properties_are_reported():
    answer = PostgresDialect((19, 0, 0)).suggest_generated_key(
        _request(
            options=GeneratedKeyOptions(start=1),
            requested=(
                GeneratedKeyProperty.PREFERENCE,
                GeneratedKeyProperty.OPTIONS,
                GeneratedKeyProperty.SEQUENCE,
            ),
        )
    )
    assert {report.name for report in answer.property_reports} == {
        GeneratedKeyProperty.PREFERENCE.value,
        GeneratedKeyProperty.OPTIONS.value,
        GeneratedKeyProperty.SEQUENCE.value,
    }
