# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/functions/test_pgroonga_typed_args.py
"""PGroonga operators are predicates, and its optional parameters are named.

Three framework gaps used to be visible only through raw SQL:

* ``tsvector &@~ query`` is a **boolean** a ``WHERE`` clause consumes, but the
  factory returned a value expression, so the tree said one thing and the type
  system another. The factories now return ``OperatorPredicate``, whose operator
  is a member of the backend-owned ``PgRoongaOperator`` enum;
* ``pgroonga_condition(query, weights => ARRAY[...])`` and the optional ``width``
  of ``pgroonga_snippet_html`` take *named* parameters. They are stated as
  ``NamedArgument`` (name = identifier, value = typed expression), and the
  dialect answers the separator;
* a member the dialect does not map is refused by name.

**Not server-verified.** These are render assertions; the live-server behaviour
is covered by the opt-in PGroonga integration tests.
"""
import enum

import pytest

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    LogicalPredicate,
    OperatorPredicate,
    Parameter,
    QueryStatement,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.bases.bases import SQLPredicate
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.functions.pgroonga import (
    PgRoongaOperator,
    pgroonga_condition,
    pgroonga_match,
    pgroonga_query,
    pgroonga_score,
    pgroonga_snippet_html,
)


@pytest.fixture
def dialect() -> PostgresDialect:
    return PostgresDialect(version=(17, 0, 0))


class ForeignOperator(str, enum.Enum):
    """A member no dialect maps."""

    SOMETHING = "??"


class TestOwnedOperatorSet:
    def test_every_factory_returns_a_predicate(self, dialect):
        for expression in (
            pgroonga_match(dialect, "body", "x"),
            pgroonga_query(dialect, "body", "x OR y"),
        ):
            assert isinstance(expression, OperatorPredicate)
            assert isinstance(expression, SQLPredicate)

    def test_the_operator_is_a_member_of_the_closed_set(self, dialect):
        expression = pgroonga_query(dialect, "body", "x")

        assert expression.operator is PgRoongaOperator.QUERY_MATCH
        assert expression.operator.value == "&@~"

    def test_the_predicate_is_a_where_clause_by_type(self, dialect):
        """A value expression could only reach WHERE by runtime tolerance."""
        match = pgroonga_query(dialect, "body", "groonga OR relational")
        other = ComparisonPredicate(
            dialect, "eq", Column(dialect, "lang", name_need_quote=False),
            Parameter(dialect, "en"),
        )
        where = LogicalPredicate(dialect, "and", match, other)

        query = QueryStatement(
            dialect,
            select=[Column(dialect, "id")],
            from_=Table(dialect, "docs"),
            where=where,
        )

        sql, params = query.to_sql()

        assert '"body" &@~ %s and lang = %s' in sql
        assert params == ("groonga OR relational", "en")

    def test_an_unmapped_member_is_refused_by_name(self, dialect):
        node = OperatorPredicate(
            dialect,
            ForeignOperator.SOMETHING,
            Column(dialect, "body"),
            Parameter(dialect, "x"),
        )

        with pytest.raises(UnsupportedFeatureError, match="SOMETHING"):
            node.to_sql()

    def test_the_enumerated_symbols_are_the_operators(self, dialect):
        for member in PgRoongaOperator:
            assert dialect.operator_symbol(member) == member.value


class TestNamedArguments:
    def test_postgres_answers_the_named_argument_separator(self, dialect):
        assert dialect.supports_named_arguments() is True
        assert dialect.named_argument_operator() == "=>"

    def test_snippet_width_is_a_named_argument(self, dialect):
        sql, params = pgroonga_snippet_html(dialect, "content", ["groonga"], width=200).to_sql()

        assert sql == 'PGROONGA_SNIPPET_HTML("content", %s, width => %s)'
        assert params == (["groonga"], 200)

    def test_snippet_without_width_keeps_the_positional_shape(self, dialect):
        sql, params = pgroonga_snippet_html(dialect, "content", ["groonga"]).to_sql()

        assert sql == 'PGROONGA_SNIPPET_HTML("content", %s)'
        assert params == (["groonga"],)

    def test_condition_states_its_optional_parameters_by_name(self, dialect):
        sql, params = pgroonga_condition(
            dialect,
            "groonga OR relational",
            weights=["1.0", "2.0"],
            fuzzy_max_distance=2,
        ).to_sql()

        assert sql == "PGROONGA_CONDITION(%s, weights => %s, fuzzy_max_distance => %s)"
        assert params == ("groonga OR relational", ["1.0", "2.0"], 2)

    def test_condition_without_options_is_only_the_query(self, dialect):
        sql, params = pgroonga_condition(dialect, "groonga").to_sql()

        assert sql == "PGROONGA_CONDITION(%s)"
        assert params == ("groonga",)

    def test_named_arguments_are_ordered_as_given(self, dialect):
        sql, params = pgroonga_condition(
            dialect,
            "q",
            scorers=["scorer_tf_idf"],
            match_columns=["title", "body"],
        ).to_sql()

        assert sql == "PGROONGA_CONDITION(%s, scorers => %s, match_columns => %s)"
        assert params == ("q", ["scorer_tf_idf"], ["title", "body"])

    def test_a_condition_joins_a_match_predicate_in_one_query(self, dialect):
        """The condition value is a normal expression argument."""
        condition = pgroonga_condition(dialect, "groonga", weights=["2.0", "1.0"])
        match = OperatorPredicate(
            dialect,
            PgRoongaOperator.QUERY_MATCH,
            Column(dialect, "body"),
            condition,
        )
        query = QueryStatement(
            dialect,
            select=[Column(dialect, "id"), pgroonga_score(dialect)],
            from_=Table(dialect, "docs"),
            where=match,
        )

        sql, params = query.to_sql()

        assert sql == (
            'SELECT "id", PGROONGA_SCORE(tableoid, ctid) FROM "docs" '
            "WHERE \"body\" &@~ PGROONGA_CONDITION(%s, weights => %s)"
        )
        assert params == ("groonga", ["2.0", "1.0"])
