# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/rule.py
"""PostgreSQL RULE DDL implementation.

Implements CREATE/DROP RULE DDL formatting for the postgres dialect.

Version Requirements:
- CREATE/DROP RULE: PostgreSQL 9.6+ (all supported versions)
"""

from typing import List, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Table

if TYPE_CHECKING:
    from ...expression.statements.ddl.rule import (
        PostgresCreateRuleStatement,
        PostgresDropRuleStatement,
    )


class PostgresRuleMixin:
    """PostgreSQL RULE DDL implementation."""

    __capability_gate__ = False

    _RULE_EVENTS = {"SELECT", "INSERT", "UPDATE", "DELETE"}

    def supports_rule_ddl(self) -> bool:
        """CREATE/DROP RULE require PostgreSQL 9.6+."""
        return self.version_at_least((9, 6, 0))

    def _format_rule_target(self, schema: Optional[str], table_name: str) -> str:
        return self._format_schema_object_name(
            Table(self, table_name, schema_name=schema)
        )

    def format_create_rule_statement(
        self, expr: "PostgresCreateRuleStatement"
    ) -> Tuple[str, tuple]:
        """Format a CREATE RULE statement (PostgreSQL-specific)."""
        if not self.supports_rule_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE RULE",
                suggestion="requires PostgreSQL 9.6+",
            )

        event = expr.event.upper()
        if event not in self._RULE_EVENTS:
            raise ValueError(
                f"CREATE RULE event must be one of {sorted(self._RULE_EVENTS)}, got {expr.event!r}"
            )
        if expr.instead and expr.also:
            raise ValueError("CREATE RULE: ALSO and INSTEAD are mutually exclusive")

        command_count = sum(
            [
                bool(expr.nothing),
                expr.command is not None,
                expr.commands is not None,
            ]
        )
        if command_count != 1:
            raise ValueError(
                "CREATE RULE requires exactly one command specification: "
                "nothing=True, command, or commands"
            )
        if expr.commands is not None and len(expr.commands) == 0:
            raise ValueError("CREATE RULE commands must not be empty")

        parts: List[str] = ["CREATE"]
        if expr.or_replace:
            parts.append("OR REPLACE")
        parts.extend(
            [
                "RULE",
                self.format_identifier(expr.name),
                "AS ON",
                event,
                "TO",
                self._format_rule_target(expr.schema, expr.table_name),
            ]
        )
        if expr.condition:
            parts.append(f"WHERE {expr.condition}")

        if expr.instead:
            do = "DO INSTEAD"
        elif expr.also:
            do = "DO ALSO"
        else:
            do = "DO"

        if expr.nothing:
            parts.extend([do, "NOTHING"])
        elif expr.command is not None:
            parts.extend([do, expr.command])
        else:
            assert expr.commands is not None
            inner = "; ".join(expr.commands)
            parts.extend([do, f"({inner})"])

        return " ".join(parts), ()

    def format_drop_rule_statement(
        self, expr: "PostgresDropRuleStatement"
    ) -> Tuple[str, tuple]:
        """Format a DROP RULE statement (PostgreSQL-specific)."""
        if not self.supports_rule_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "DROP RULE",
                suggestion="requires PostgreSQL 9.6+",
            )
        if expr.cascade and expr.restrict:
            raise ValueError("DROP RULE: CASCADE and RESTRICT are mutually exclusive")

        parts: List[str] = ["DROP RULE"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(self.format_identifier(expr.name))
        parts.append("ON")
        parts.append(self._format_rule_target(expr.schema, expr.table_name))
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()
