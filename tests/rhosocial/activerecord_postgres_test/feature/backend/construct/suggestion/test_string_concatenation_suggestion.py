# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_string_concatenation_suggestion.py
"""PostgreSQL's concatenation answer: the ``||`` operator, or ``concat`` by name.

Both spellings exist on PostgreSQL, so a preference for either is honoured; the
operator is the default because it is what a plain concatenation expression
renders.
"""

from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.suggestion import (
    ConcatenationMechanism,
    ConcatenationProperty,
    StringConcatenationRequest,
)


def _dialect():
    return PostgresDialect((19, 0, 0))


def test_the_operator_is_the_default():
    answer = _dialect().suggest_string_concatenation()
    assert answer.mechanism is ConcatenationMechanism.OPERATOR
    assert answer.function is None


def test_the_function_preference_is_honoured_by_name():
    answer = _dialect().suggest_string_concatenation(
        StringConcatenationRequest(preferred=ConcatenationMechanism.FUNCTION)
    )
    assert answer.mechanism is ConcatenationMechanism.FUNCTION
    assert answer.function == "concat"
    assert answer.function.lower() in {
        name.lower() for name in _dialect().suggest_functions().functions
    }


def test_the_operator_preference_is_honoured():
    answer = _dialect().suggest_string_concatenation(
        StringConcatenationRequest(preferred=ConcatenationMechanism.OPERATOR, strict=True)
    )
    assert answer.mechanism is ConcatenationMechanism.OPERATOR
    assert answer.function is None


def test_reports_cover_the_requested_properties():
    requested = (
        ConcatenationProperty.MECHANISM,
        ConcatenationProperty.FUNCTION_NAME,
        ConcatenationProperty.CATALOGUE_MEMBERSHIP,
        ConcatenationProperty.OPERAND_COUNT,
    )
    answer = _dialect().suggest_string_concatenation(
        StringConcatenationRequest(requested=requested)
    )
    assert {report.name for report in answer.property_reports} == {
        item.value for item in requested
    }
