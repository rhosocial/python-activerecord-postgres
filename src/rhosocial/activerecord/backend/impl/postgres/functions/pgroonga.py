# src/rhosocial/activerecord/backend/impl/postgres/functions/pgroonga.py
"""
PostgreSQL PGroonga function factories and v2 operator factories.

Every factory takes the dialect as its first argument and returns an Expression
node.  A plain string ``column`` is a column reference; query text is a bound
Parameter value.  Pass an Expression explicitly when you need a different shape.

PGroonga documentation: https://pgroonga.github.io/reference/

The extension must be enabled first::

    CREATE EXTENSION pgroonga;

Two shapes are stated here rather than being papered over with raw SQL:

* the v2 operators are **predicates**. ``tsvector &@~ query`` yields a boolean a
  ``WHERE`` clause consumes, so each factory returns
  :class:`~...expression.predicates.operator_predicate.OperatorPredicate`, whose
  operator is a member of :class:`PgRoongaOperator` -- a closed set this backend
  owns. The symbol is mapped by the dialect
  (``PostgresPgroongaMixin.operator_symbol``), so a member the dialect does not
  map is refused by name instead of printed;
* the functions that take *optional named* parameters -- ``pgroonga_condition``
  and the optional ``width`` of ``pgroonga_snippet_html`` -- state them as
  :class:`~...expression.functions.named_argument.NamedArgument`
  (``width => 200``), because the parameter name is an identifier and the value
  is a typed expression, and PostgreSQL spells the separator.

Named arguments are not spelled here: ``PostgresExpressionMixin`` answers
``named_argument_operator()`` with ``"=>"``, and the shared formatter writes
them.
"""

import enum
from typing import Any, Optional, Sequence, Union, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.column_types import Column
from rhosocial.activerecord.backend.expression.functions import FunctionCall, NamedArgument
from rhosocial.activerecord.backend.expression.predicates.operator_predicate import (
    OperatorPredicate,
)
from rhosocial.activerecord.backend.expression.value_types import Parameter
from rhosocial.activerecord.backend.expression.bases import BaseExpression

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase

Operand = Union[str, BaseExpression]


class PgRoongaOperator(str, enum.Enum):
    """The v2 operators PGroonga adds, as a closed set.

    The value is the symbol the operator is written with; the *set* is what
    matters -- a predicate can only name a member of this enum, so no arbitrary
    token can reach ``format_operator_predicate``. ``__str__`` is ``str.__str__``
    so a member *is* the word it carries, like the other operator enums here.
    """

    __str__ = str.__str__

    #: Keyword match: ``column &@ keyword``.
    MATCH = "&@"
    #: Query-language match: ``column &@~ query``.
    QUERY_MATCH = "&@~"
    #: Keyword-array match: ``column &@| keywords``.
    MATCH_IN = "&@|"
    #: Query-language array match: ``column &@~| queries``.
    QUERY_MATCH_IN = "&@~|"
    #: Prefix match: ``column &^ prefix``.
    PREFIX_MATCH = "&^"
    #: Prefix-array match: ``column &^| prefixes``.
    PREFIX_MATCH_IN = "&^|"
    #: Regular expression match: ``column &~ pattern``.
    REGEXP_MATCH = "&~"
    #: Regular expression array match: ``column &~| patterns``.
    REGEXP_MATCH_IN = "&~|"
    #: Equal-query match (3.0.0+): ``column &=~ query``.
    EQUAL_MATCH = "&=~"


def _column(dialect: "SQLDialectBase", column: Operand) -> BaseExpression:
    """A string names a column; an Expression is used as given."""
    return Column(dialect, column) if isinstance(column, str) else column


def _literal(dialect: "SQLDialectBase", value: Any) -> BaseExpression:
    """A string is a bound value; an Expression is used as given."""
    return Parameter(dialect, value) if not isinstance(value, BaseExpression) else value


def _array(dialect: "SQLDialectBase", values: Sequence[Any]) -> BaseExpression:
    """Bind a sequence as one array parameter (or pass an Expression through)."""
    if isinstance(values, BaseExpression):
        return values
    return Parameter(dialect, list(values))


def _predicate(
    dialect: "SQLDialectBase",
    operator: PgRoongaOperator,
    column: Operand,
    value: Any,
) -> OperatorPredicate:
    """A predicate over one column and one bound value."""
    return OperatorPredicate(
        dialect, operator, _column(dialect, column), _literal(dialect, value)
    )


def _predicate_in(
    dialect: "SQLDialectBase",
    operator: PgRoongaOperator,
    column: Operand,
    values: Sequence[Any],
) -> OperatorPredicate:
    """A predicate over one column and one bound array value."""
    return OperatorPredicate(
        dialect, operator, _column(dialect, column), _array(dialect, values)
    )


def _named(dialect: "SQLDialectBase", name: str, value: Any) -> BaseExpression:
    """A named argument over a bound value (or an Expression passed through)."""
    return NamedArgument(dialect, name, _literal(dialect, value))


# === v2 operators ===


def pgroonga_match(dialect: "SQLDialectBase", column: Operand, keyword: Any) -> OperatorPredicate:
    """Full text search by one keyword: ``column &@ keyword``."""
    return _predicate(dialect, PgRoongaOperator.MATCH, column, keyword)


def pgroonga_query(dialect: "SQLDialectBase", column: Operand, query: Any) -> OperatorPredicate:
    """Full text search by query language: ``column &@~ query``.

    The query language supports ``AND`` / ``OR`` / ``!`` and quoted phrases;
    e.g. ``'groonga OR postgresql -mysql'``.
    """
    return _predicate(dialect, PgRoongaOperator.QUERY_MATCH, column, query)


def pgroonga_match_in(
    dialect: "SQLDialectBase", column: Operand, keywords: Sequence[Any]
) -> OperatorPredicate:
    """Full text search by an array of keywords: ``column &@| keywords``."""
    return _predicate_in(dialect, PgRoongaOperator.MATCH_IN, column, keywords)


def pgroonga_query_in(
    dialect: "SQLDialectBase", column: Operand, queries: Sequence[Any]
) -> OperatorPredicate:
    """Search by an array of query-language strings: ``column &@~| queries``."""
    return _predicate_in(dialect, PgRoongaOperator.QUERY_MATCH_IN, column, queries)


def pgroonga_prefix(dialect: "SQLDialectBase", column: Operand, prefix: Any) -> OperatorPredicate:
    """Prefix search: ``column &^ prefix`` (needs term search opclass)."""
    return _predicate(dialect, PgRoongaOperator.PREFIX_MATCH, column, prefix)


def pgroonga_prefix_in(
    dialect: "SQLDialectBase", column: Operand, prefixes: Sequence[Any]
) -> OperatorPredicate:
    """Prefix search by an array: ``column &^| prefixes``."""
    return _predicate_in(dialect, PgRoongaOperator.PREFIX_MATCH_IN, column, prefixes)


def pgroonga_regexp(dialect: "SQLDialectBase", column: Operand, pattern: Any) -> OperatorPredicate:
    """Regular expression search: ``column &~ pattern``."""
    return _predicate(dialect, PgRoongaOperator.REGEXP_MATCH, column, pattern)


def pgroonga_regexp_in(
    dialect: "SQLDialectBase", column: Operand, patterns: Sequence[Any]
) -> OperatorPredicate:
    """Regular expression search by an array: ``column &~| patterns``."""
    return _predicate_in(dialect, PgRoongaOperator.REGEXP_MATCH_IN, column, patterns)


def pgroonga_equal_query(
    dialect: "SQLDialectBase", column: Operand, query: Any
) -> OperatorPredicate:
    """Equal search by query language: ``column &=~ query`` (3.0.0+)."""
    return _predicate(dialect, PgRoongaOperator.EQUAL_MATCH, column, query)


# === functions ===


def pgroonga_score(dialect: "SQLDialectBase") -> FunctionCall:
    """Score of the current row for PGroonga ranking.

    Produces ``pgroonga_score(tableoid, ctid)`` -- use it in SELECT / ORDER BY
    together with a match predicate in WHERE.
    """
    return FunctionCall(
        dialect,
        "pgroonga_score",
        # Fixed lowercase system column names: quote-free identifiers, never
        # user data. Column keeps them typed instead of embedding SQL text.
        Column(dialect, "tableoid", name_need_quote=False),
        Column(dialect, "ctid", name_need_quote=False),
    )


def _keywords(
    dialect: "SQLDialectBase", keywords: Sequence[Any]
) -> BaseExpression:
    return _array(dialect, keywords)


def pgroonga_snippet_html(
    dialect: "SQLDialectBase",
    target: Operand,
    keywords: Sequence[Any],
    *,
    width: Any = None,
) -> FunctionCall:
    """HTML snippet with the matched keywords wrapped in tags.

    Args:
        dialect: The PostgreSQL dialect.
        target: The column (a string names it) or an expression.
        keywords: The keywords to wrap; bound as one array value.
        width: Optional snippet width in bytes. PostgreSQL takes it as the third
            parameter, and it is stated by name (``width => 200``) so the call is
            readable and the parameter name is the identifier the server knows.

    Returns:
        The function call node.
    """
    args = [_column(dialect, target), _keywords(dialect, keywords)]
    if width is not None:
        args.append(_named(dialect, "width", width))
    return FunctionCall(dialect, "pgroonga_snippet_html", *args)


def pgroonga_highlight_html(
    dialect: "SQLDialectBase",
    target: Operand,
    keywords: Sequence[Any],
) -> FunctionCall:
    """HTML text with the matched keywords highlighted."""
    return FunctionCall(dialect, "pgroonga_highlight_html", _column(dialect, target), _keywords(dialect, keywords))


def pgroonga_match_positions_byte(
    dialect: "SQLDialectBase",
    target: Operand,
    keywords: Sequence[Any],
) -> FunctionCall:
    """Match positions in bytes (for byte-oriented slicing)."""
    return FunctionCall(
        dialect, "pgroonga_match_positions_byte", _column(dialect, target), _keywords(dialect, keywords)
    )


def pgroonga_match_positions_character(
    dialect: "SQLDialectBase",
    target: Operand,
    keywords: Sequence[Any],
) -> FunctionCall:
    """Match positions in characters (safe for CJK text)."""
    return FunctionCall(
        dialect, "pgroonga_match_positions_character", _column(dialect, target), _keywords(dialect, keywords)
    )


def pgroonga_query_escape(dialect: "SQLDialectBase", value: Any) -> FunctionCall:
    """Escape a string so it is treated as a literal keyword in query syntax."""
    return FunctionCall(dialect, "pgroonga_query_escape", _literal(dialect, value))


def pgroonga_query_extract_keywords(
    dialect: "SQLDialectBase", query: Any
) -> FunctionCall:
    """Extract keywords from a query-language string."""
    return FunctionCall(dialect, "pgroonga_query_extract_keywords", _literal(dialect, query))


def pgroonga_condition(
    dialect: "SQLDialectBase",
    query: Any,
    *,
    weights: Optional[Sequence[Any]] = None,
    scorers: Optional[Sequence[Any]] = None,
    column_name: Any = None,
    match_columns: Optional[Sequence[Any]] = None,
    fuzzy_max_distance: Any = None,
) -> FunctionCall:
    """Create a PGroonga condition object for query-language matching.

    ``pgroonga_condition`` accepts named parameters on the server, and each
    optional one is stated here as a named argument so the parameter name is an
    identifier the server recognises rather than a positional guess. The
    positional ``query`` is the query-language string.

    Args:
        dialect: The PostgreSQL dialect.
        query: The query-language string (bound).
        weights: Per-column weights, in select-list order.
        scorers: Per-column scorer names.
        column_name: Restrict the search to one column.
        match_columns: Restrict the search to the named columns.
        fuzzy_max_distance: Maximum edit distance for fuzzy matching.

    Returns:
        The function call node; the server turns the condition into a
        ``pgroonga_condition`` value usable with ``&@~``.
    """
    args: list = [_literal(dialect, query)]
    for name, value in (
        ("weights", weights),
        ("scorers", scorers),
        ("column_name", column_name),
        ("match_columns", match_columns),
        ("fuzzy_max_distance", fuzzy_max_distance),
    ):
        if value is not None:
            args.append(_named(dialect, name, value))
    return FunctionCall(dialect, "pgroonga_condition", *args)


def pgroonga_command(
    dialect: "SQLDialectBase", name: Any, *arguments: Any
) -> FunctionCall:
    """Run a Groonga command directly (advanced escape hatch)."""
    return FunctionCall(
        dialect, "pgroonga_command", _literal(dialect, name), *(_literal(dialect, arg) for arg in arguments)
    )


__all__ = [
    "PgRoongaOperator",
    "pgroonga_match",
    "pgroonga_query",
    "pgroonga_match_in",
    "pgroonga_query_in",
    "pgroonga_prefix",
    "pgroonga_prefix_in",
    "pgroonga_regexp",
    "pgroonga_regexp_in",
    "pgroonga_equal_query",
    "pgroonga_score",
    "pgroonga_snippet_html",
    "pgroonga_highlight_html",
    "pgroonga_match_positions_byte",
    "pgroonga_match_positions_character",
    "pgroonga_query_escape",
    "pgroonga_query_extract_keywords",
    "pgroonga_condition",
    "pgroonga_command",
]
