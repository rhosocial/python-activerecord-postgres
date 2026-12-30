# src/rhosocial/activerecord/backend/impl/postgres/protocols/ddl/trigger.py
"""PostgreSQL trigger DDL protocol definition.

This module contains the PostgresTriggerSupport protocol which defines
the interface for PostgreSQL's native trigger DDL features.
"""

from typing import TYPE_CHECKING, Protocol, runtime_checkable, Tuple

from rhosocial.activerecord.backend.dialect.protocols import (
    CreateTriggerSupport,
    DropTriggerSupport,
    TriggerObjectSupport,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import CreateTriggerStatement, DropTriggerStatement
    from ...expression.statements.ddl import PostgresCreateTriggerStatement, PostgresDropTriggerStatement


@runtime_checkable
class PostgresTriggerSupport(
    CreateTriggerSupport,
    DropTriggerSupport,
    TriggerObjectSupport,
    Protocol,
):
    """PostgreSQL trigger DDL protocol.

    Feature Source: Native support (no extension required)

    PostgreSQL trigger features beyond SQL:1999 standard:
    - EXECUTE FUNCTION syntax (instead of EXECUTE proc_name)
    - REFERENCING clause for OLD/NEW row references
    - WHEN condition with arbitrary expressions
    - FOR EACH STATEMENT triggers
    - INSTEAD OF triggers for views
    - Multiple events with OR syntax
    - UPDATE OF column_list syntax
    - Constraint triggers with DEFERRABLE

    Official Documentation:
    - CREATE TRIGGER: https://www.postgresql.org/docs/current/sql-createtrigger.html
    - Trigger Functions: https://www.postgresql.org/docs/current/triggers.html

    Version Requirements:
    - Basic triggers: All versions
    - Constraint triggers: PostgreSQL 9.1+
    - Transition tables: PostgreSQL 10+
    """

    def supports_trigger_referencing(self) -> bool:
        """Whether REFERENCING clause is supported.

        Native feature, PostgreSQL 10+.
        Allows referencing OLD/NEW tables in triggers.
        """
        ...

    def supports_trigger_when(self) -> bool:
        """Whether WHEN condition is supported.

        Native feature, all versions.
        Allows conditional trigger execution.
        """
        ...

    def supports_statement_trigger(self) -> bool:
        """Whether FOR EACH STATEMENT triggers are supported.

        Native feature, all versions.
        Triggers execute once per statement, not per row.
        """
        ...

    def supports_instead_of_trigger(self) -> bool:
        """Whether INSTEAD OF triggers are supported.

        Native feature, all versions.
        Used for views to make them updatable.
        """
        ...

    def supports_trigger_if_not_exists(self) -> bool:
        """Whether ``CREATE TRIGGER IF NOT EXISTS`` is supported.

        Not a PostgreSQL clause, on any version: the ``CREATE TRIGGER``
        synopsis is ``CREATE [ OR REPLACE ] [ CONSTRAINT ] TRIGGER ...``, and
        this probe answers ``False``. ``CREATE OR REPLACE TRIGGER``
        (PostgreSQL 14+) is a different clause, carried by a different field.
        """
        ...

    def supports_trigger_or_replace(self) -> bool:
        """Whether ``CREATE OR REPLACE TRIGGER`` is supported.

        Native feature, PostgreSQL 14+. Distinct from the never-existing
        ``IF NOT EXISTS`` clause: ``OR REPLACE`` replaces an existing trigger
        instead of silently doing nothing.
        """
        ...

    def format_create_trigger_statement(self, expr: "CreateTriggerStatement") -> Tuple[str, tuple]:
        """Format CREATE TRIGGER statement.

        PostgreSQL uses 'EXECUTE FUNCTION func_name()' syntax.
        """
        ...

    def format_postgres_create_trigger_statement(self, expr: "PostgresCreateTriggerStatement") -> Tuple[str, tuple]:
        """Format ``CREATE [ OR REPLACE ] TRIGGER ... EXECUTE FUNCTION fn(args)``.

        Renders the two clauses core's node cannot carry: ``OR REPLACE``
        (PostgreSQL 14+) and the trigger function's literal arguments.
        """
        ...

    def format_drop_trigger_statement(self, expr: "DropTriggerStatement") -> Tuple[str, tuple]:
        """Format DROP TRIGGER statement."""
        ...

    def format_postgres_drop_trigger_statement(self, expr: "PostgresDropTriggerStatement") -> Tuple[str, tuple]:
        """Format ``DROP TRIGGER [ IF EXISTS ] name ON table [ CASCADE | RESTRICT ]``."""
        ...
