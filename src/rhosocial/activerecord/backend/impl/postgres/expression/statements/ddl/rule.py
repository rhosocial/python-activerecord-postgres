# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/rule.py
"""
PostgreSQL DDL expressions: RULE objects.

PostgreSQL Documentation:
- CREATE RULE: https://www.postgresql.org/docs/current/sql-createrule.html
- DROP RULE:   https://www.postgresql.org/docs/current/sql-droprule.html

Version Requirements:
- CREATE/DROP RULE: PostgreSQL 9.6+ (all supported versions)
"""

from typing import Optional, Sequence, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


__all__ = [
    "PostgresCreateRuleStatement",
    "PostgresDropRuleStatement",
]


class PostgresCreateRuleStatement(BaseExpression):
    """PostgreSQL CREATE RULE statement expression.

    Attributes:
        name: Rule name.
        table_name: Target table or view name.
        event: Event name: SELECT, INSERT, UPDATE, or DELETE.
        schema: Optional schema for the target relation.
        or_replace: When True, add ``OR REPLACE``.
        condition: Optional raw SQL condition (without ``WHERE``).
        instead: When True emit ``DO INSTEAD``; otherwise ``DO ALSO`` unless
            ``also`` is False and ``instead`` is False in which case DO is used.
        also: When True emit ``DO ALSO``. Mutually exclusive with ``instead``.
        command: Optional raw SQL command string for single-command rules.
        commands: Optional raw SQL command strings for multi-command rules.
        nothing: When True emit ``DO [ALSO|INSTEAD] NOTHING``.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        table_name: str,
        event: str,
        schema: Optional[str] = None,
        *,
        or_replace: bool = False,
        condition: Optional[str] = None,
        instead: bool = False,
        also: bool = False,
        command: Optional[str] = None,
        commands: Optional[Sequence[str]] = None,
        nothing: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.table_name = table_name
        self.event = event
        self.schema = schema
        self.or_replace = or_replace
        self.condition = condition
        self.instead = instead
        self.also = also
        self.command = command
        self.commands = tuple(commands) if commands is not None else None
        self.nothing = nothing

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_rule_statement"


class PostgresDropRuleStatement(BaseExpression):
    """PostgreSQL DROP RULE statement expression.

    Attributes:
        name: Rule name.
        table_name: Target table or view name.
        schema: Optional schema for the target relation.
        if_exists: When True, add ``IF EXISTS``.
        cascade: When True, add ``CASCADE``.
        restrict: When True, add ``RESTRICT``.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        table_name: str,
        schema: Optional[str] = None,
        if_exists: bool = False,
        cascade: bool = False,
        restrict: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.table_name = table_name
        self.schema = schema
        self.if_exists = if_exists
        self.cascade = cascade
        self.restrict = restrict

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_drop_rule_statement"
