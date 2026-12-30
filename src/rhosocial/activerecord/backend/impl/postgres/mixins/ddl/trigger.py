# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/trigger.py
from typing import TYPE_CHECKING, Tuple

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Function, Table, Trigger

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import CreateTriggerStatement, DropTriggerStatement
    from ...expression.statements.ddl import PostgresCreateTriggerStatement, PostgresDropTriggerStatement


class PostgresTriggerMixin:
    """PostgreSQL trigger DDL implementation.

    PostgreSQL uses 'EXECUTE FUNCTION func_name()' syntax instead of
    the SQL:1999 standard 'EXECUTE func_name'.

    Three spellings live here, one per statement shape: ``CREATE TRIGGER`` for
    core's portable node, ``CREATE [ OR REPLACE ] TRIGGER ... EXECUTE FUNCTION
    fn(args)`` and ``DROP TRIGGER [ IF EXISTS ] name ON table [ CASCADE |
    RESTRICT ]`` for the PostgreSQL-owned nodes in
    ``expression.statements.ddl.trigger``. ``CREATE TRIGGER IF NOT EXISTS`` has
    never existed here and is refused by name.
    """

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_trigger_gate(self, expr: object) -> bool:
        """One check: trigger is available. Returns True or raises."""
        if not self.supports_trigger():
            raise UnsupportedFeatureError(self.name, "trigger")
        return True

    def supports_trigger(self) -> bool:
        """Triggers are supported in all versions."""
        return True

    def supports_create_trigger(self) -> bool:
        """CREATE TRIGGER is supported in all versions."""
        return True

    def supports_drop_trigger(self) -> bool:
        """DROP TRIGGER is supported in all versions."""
        return True

    def supports_trigger_referencing(self) -> bool:
        """REFERENCING clause is supported since PostgreSQL 10."""
        return self.version_at_least((10, 0, 0))

    def supports_trigger_when(self) -> bool:
        """WHEN condition is supported in all modern versions."""
        return True

    def supports_statement_trigger(self) -> bool:
        """FOR EACH STATEMENT is supported."""
        return True

    def supports_instead_of_trigger(self) -> bool:
        """INSTEAD OF triggers are supported."""
        return True

    def supports_trigger_if_not_exists(self) -> bool:
        """PostgreSQL has no ``CREATE TRIGGER IF NOT EXISTS`` clause.

        The ``CREATE TRIGGER`` synopsis is ``CREATE [ OR REPLACE ]
        [ CONSTRAINT ] TRIGGER name ...`` on every version up to and
        including PostgreSQL 18; no release ever carried ``IF NOT EXISTS``.
        ``OR REPLACE`` (PostgreSQL 14+) is a different clause and a different
        expression field, not a spelling of this one.
        """
        return False

    def supports_trigger_if_exists(self) -> bool:
        """``DROP TRIGGER IF EXISTS`` is supported on every supported version.

        The synopsis is ``DROP TRIGGER [ IF EXISTS ] name ON table_name
        [ CASCADE | RESTRICT ]`` in the PostgreSQL 9.6 documentation (this
        backend's baseline) and in the current documentation.
        """
        return True

    def supports_trigger_or_replace(self) -> bool:
        """``CREATE OR REPLACE TRIGGER`` is native since PostgreSQL 14.

        Not to be confused with ``CREATE TRIGGER IF NOT EXISTS``, which no
        PostgreSQL release has ever had (:meth:`supports_trigger_if_not_exists`).
        ``OR REPLACE`` is a different clause, carried as its own field on
        :class:`PostgresCreateTriggerStatement`.
        """
        return self.version_at_least((14, 0, 0))

    # One-check validators mirroring core's CreateTriggerMixin / DropTriggerMixin.
    # Each returns True or raises the same UnsupportedFeatureError as core; the
    # probes they consult are the backend answers above.

    def validate_create_trigger_supported(self, expr) -> bool:
        """One check: triggers are supported. Returns True or raises."""
        if not self.supports_trigger():
            raise UnsupportedFeatureError(self.name, "triggers")
        return True

    def validate_create_trigger_if_not_exists_supported(self, expr) -> bool:
        """One check: CREATE TRIGGER IF NOT EXISTS is supported. Returns True or raises."""
        if expr.if_not_exists and not self.supports_trigger_if_not_exists():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TRIGGER IF NOT EXISTS",
                f"{self.name} does not support CREATE TRIGGER IF NOT EXISTS.",
            )
        return True

    def validate_create_trigger_or_replace_supported(self, expr) -> bool:
        """One check: CREATE OR REPLACE TRIGGER is supported. Returns True or raises.

        The probe answers ``False`` for a dialect with no version, because a
        capability nobody has confirmed is not claimed. Formatting follows
        operation-contracts §6 instead: a gate needs a version to compare
        against, so an un-adapted dialect keeps formatting, and a *known* version
        below 14 is refused by name.
        """
        if not expr.or_replace or self.version_or_none is None:
            return True
        if not self.supports_trigger_or_replace():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE OR REPLACE TRIGGER",
                f"{self.name} does not support CREATE OR REPLACE TRIGGER "
                f"(it requires PostgreSQL 14+).",
            )
        return True

    def validate_create_trigger_referencing_supported(self, expr) -> bool:
        """One check: CREATE TRIGGER REFERENCING is supported. Returns True or raises."""
        if expr.referencing and not self.supports_trigger_referencing():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TRIGGER REFERENCING",
                f"{self.name} does not support CREATE TRIGGER REFERENCING.",
            )
        return True

    def validate_create_trigger_when_supported(self, expr) -> bool:
        """One check: CREATE TRIGGER WHEN is supported. Returns True or raises."""
        if expr.condition and not self.supports_trigger_when():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TRIGGER WHEN",
                f"{self.name} does not support CREATE TRIGGER WHEN.",
            )
        return True

    def validate_drop_trigger_supported(self, expr) -> bool:
        """One check: the dialect has triggers to drop. Returns True or raises."""
        if not self.supports_trigger():
            raise UnsupportedFeatureError(self.name, "triggers")
        return True

    def validate_drop_trigger_if_exists_supported(self, expr) -> bool:
        """One check: DROP TRIGGER IF EXISTS is supported. Returns True or raises."""
        if expr.if_exists and not self.supports_trigger_if_exists():
            raise UnsupportedFeatureError(
                self.name,
                "DROP TRIGGER IF EXISTS",
                f"{self.name} does not support DROP TRIGGER IF EXISTS.",
            )
        return True

    def format_create_trigger_statement(self, expr: "CreateTriggerStatement") -> Tuple[str, tuple]:
        """Format CREATE TRIGGER statement (PostgreSQL syntax).

        PostgreSQL uses ``EXECUTE FUNCTION func_name()`` instead of standard ``EXECUTE func_name``.

        Supported expression attributes:

        - ``expr.if_not_exists`` — refused: PostgreSQL's ``CREATE TRIGGER``
          synopsis has no ``IF NOT EXISTS`` clause on any version.
        - ``expr.trigger`` — the trigger being created, which formats its own name.
        - ``expr.timing`` — ``BEFORE``, ``AFTER``, or ``INSTEAD OF``.
        - ``expr.events`` — list of event types (``INSERT``, ``UPDATE``, ``DELETE``, ``TRUNCATE``).
        - ``expr.update_columns`` — column list for ``UPDATE OF``.
        - ``expr.table`` — the target table, which formats its own name.
        - ``expr.referencing`` — ``REFERENCING`` clause string (PG 10+).
        - ``expr.level`` — ``FOR EACH ROW`` or ``FOR EACH STATEMENT``.
        - ``expr.condition`` — ``WHEN`` predicate expression.
        - ``expr.function`` — the function to execute, which formats its own
          name.

        Args:
            expr: Expression instance with trigger attributes

        Returns:
            Tuple of (SQL string, params tuple)

        Raises:
            UnsupportedFeatureError: ``expr.if_not_exists`` is set. PostgreSQL
                has no ``CREATE TRIGGER IF NOT EXISTS`` clause, so the
                statement is refused rather than formatted without the
                qualifier the caller asked for.
        """
        self.validate_trigger_gate(expr)

        if not isinstance(expr.trigger, Trigger):
            raise TypeError(
                f"CreateTriggerStatement.trigger must be a Trigger, "
                f"got {type(expr.trigger).__name__}"
            )
        if not isinstance(expr.table, Table):
            raise TypeError(
                f"CreateTriggerStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )

        parts = ["CREATE TRIGGER"]

        if expr.if_not_exists:
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TRIGGER IF NOT EXISTS",
                f"{self.name} has no CREATE TRIGGER IF NOT EXISTS clause; "
                f"the CREATE TRIGGER synopsis takes OR REPLACE instead.",
            )

        parts.append(expr.trigger.to_sql()[0])

        parts.append(expr.timing.value)

        if expr.update_columns:
            cols = ", ".join(self.format_identifier(c) for c in expr.update_columns)
            events_str = f"UPDATE OF {cols}"
        else:
            events_str = " OR ".join(e.value for e in expr.events)
        parts.append(events_str)

        parts.append("ON")
        parts.append(expr.table.to_sql()[0])

        if expr.referencing and self.supports_trigger_referencing():
            parts.append(expr.referencing)

        if expr.level:
            parts.append(expr.level.value)

        all_params = []
        if expr.condition and self.supports_trigger_when():
            cond_sql, cond_params = expr.condition.to_sql()
            parts.append(f"WHEN ({cond_sql})")
            all_params.extend(cond_params)

        parts.append("EXECUTE FUNCTION")
        parts.append(f"{expr.function.to_sql()[0]}()")

        return " ".join(parts), tuple(all_params)

    def format_drop_trigger_statement(self, expr: "DropTriggerStatement") -> Tuple[str, tuple]:
        """Format DROP TRIGGER statement (PostgreSQL syntax).

        - ``expr.if_exists`` — add ``IF EXISTS``.
        - ``expr.trigger`` — the trigger being dropped, which formats its own name.
        - ``expr.table`` — the table the trigger is attached to, formatted as the
          mandatory ``ON <table>`` clause.

        Args:
            expr: Expression instance with trigger attributes

        Returns:
            Tuple of (SQL string, empty params tuple)

        Raises:
            TypeError: ``expr.trigger`` is not a :class:`Trigger`, or
                ``expr.table`` is set and is not a :class:`Table`.
            ValueError: ``expr.table`` is unset. PostgreSQL's synopsis is
                ``DROP TRIGGER [ IF EXISTS ] name ON table_name
                [ CASCADE | RESTRICT ]``: a trigger-only drop would format and
                then be rejected by the server, so it is refused here by name.
                Use :class:`PostgresDropTriggerStatement` for the full form,
                including the conflict clause.
            UnsupportedFeatureError: ``expr.if_exists`` is set and the probe says
                the dialect has no ``IF EXISTS`` clause.
        """
        self.validate_trigger_gate(expr)

        if not isinstance(expr.trigger, Trigger):
            raise TypeError(
                f"DropTriggerStatement.trigger must be a Trigger, "
                f"got {type(expr.trigger).__name__}"
            )
        if expr.table is not None and not isinstance(expr.table, Table):
            raise TypeError(
                f"DropTriggerStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )
        if expr.table is None:
            raise ValueError(
                "DROP TRIGGER requires a table: PostgreSQL's grammar is "
                "'DROP TRIGGER [ IF EXISTS ] name ON table_name', so a "
                "trigger-only drop is not renderable. Pass table=<Table>."
            )
        parts = ["DROP TRIGGER"]

        if expr.if_exists:
            if not self.supports_trigger_if_exists():
                raise UnsupportedFeatureError(
                    self.name,
                    "DROP TRIGGER IF EXISTS",
                    f"{self.name} does not support DROP TRIGGER IF EXISTS.",
                )
            parts.append("IF EXISTS")

        parts.append(expr.trigger.to_sql()[0])

        if expr.table is not None:
            parts.append("ON")
            parts.append(expr.table.to_sql()[0])

        return " ".join(parts), ()

    def format_postgres_create_trigger_statement(self, expr: "PostgresCreateTriggerStatement") -> Tuple[str, tuple]:
        """Format PostgreSQL's ``CREATE [ OR REPLACE ] TRIGGER``.

        Formats the clauses core's node cannot spell: ``OR REPLACE`` (gated on
        PostgreSQL 14+) and the ``EXECUTE FUNCTION fn(arguments)`` list. The
        argument literals are escaped through ``format_literal``: a DDL
        statement carries no bind parameters, and PostgreSQL requires the
        trigger's arguments to be string constants.

        Args:
            expr: :class:`PostgresCreateTriggerStatement`.

        Returns:
            Tuple of (SQL string, params tuple). ``params`` is empty -- the
            ``WHEN`` condition of a DDL statement formats inline.

        Raises:
            TypeError: ``expr.trigger`` is not a :class:`Trigger`, or
                ``expr.table`` is not a :class:`Table`.
            ValueError: ``expr.if_not_exists`` is set -- PostgreSQL has no
                ``CREATE TRIGGER IF NOT EXISTS`` clause on any version; the form
                it offers is ``OR REPLACE``, which is a different field.
            UnsupportedFeatureError: ``expr.or_replace`` is set below PostgreSQL
                14, or the node carries a statement ``body`` -- a body-shaped
                trigger is the SQLite / MySQL / SQL Server form, and PostgreSQL
                triggers execute a function.
        """
        self.validate_trigger_gate(expr)

        if not isinstance(expr.trigger, Trigger):
            raise TypeError(
                f"PostgresCreateTriggerStatement.trigger must be a Trigger, "
                f"got {type(expr.trigger).__name__}"
            )
        if not isinstance(expr.table, Table):
            raise TypeError(
                f"PostgresCreateTriggerStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )
        if expr.body is not None:
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TRIGGER with a statement body",
                f"{self.name} triggers execute a function: a statement-body "
                f"trigger is the SQLite / MySQL / SQL Server form, not this one.",
            )
        if not isinstance(expr.function, Function):
            raise TypeError(
                f"PostgresCreateTriggerStatement.function must be a Function, "
                f"got {type(expr.function).__name__}"
            )
        if expr.if_not_exists:
            raise ValueError(
                "PostgreSQL has no CREATE TRIGGER IF NOT EXISTS clause on any "
                "version; use or_replace=True (PostgreSQL 14+) instead."
            )
        self.validate_create_trigger_or_replace_supported(expr)

        parts = ["CREATE"]
        if expr.or_replace:
            parts.append("OR REPLACE")
        parts.append("TRIGGER")
        parts.append(expr.trigger.to_sql()[0])

        parts.append(expr.timing.value)

        if expr.update_columns:
            cols = ", ".join(self.format_identifier(c) for c in expr.update_columns)
            events_str = f"UPDATE OF {cols}"
        else:
            events_str = " OR ".join(e.value for e in expr.events)
        parts.append(events_str)

        parts.append("ON")
        parts.append(expr.table.to_sql()[0])

        if expr.referencing and self.supports_trigger_referencing():
            parts.append(expr.referencing)

        if expr.level:
            parts.append(expr.level.value)

        all_params = []
        if expr.condition and self.supports_trigger_when():
            cond_sql, cond_params = expr.condition.to_sql()
            parts.append(f"WHEN ({cond_sql})")
            all_params.extend(cond_params)

        arguments = ", ".join(self.format_literal(argument) for argument in expr.execute_arguments)
        parts.append("EXECUTE FUNCTION")
        parts.append(f"{expr.function.to_sql()[0]}({arguments})")

        return " ".join(parts), tuple(all_params)

    def format_postgres_drop_trigger_statement(self, expr: "PostgresDropTriggerStatement") -> Tuple[str, tuple]:
        """Format PostgreSQL's ``DROP TRIGGER`` in its complete form.

        Formats ``DROP TRIGGER [ IF EXISTS ] name ON table_name
        [ CASCADE | RESTRICT ]``. The table is mandatory in PostgreSQL's
        grammar, so a node without one is refused rather than formatted as an
        ungrammatical statement.

        Args:
            expr: :class:`PostgresDropTriggerStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            TypeError: ``expr.trigger`` is not a :class:`Trigger`, or
                ``expr.table`` is not a :class:`Table`.
            ValueError: ``expr.table`` is unset.
        """
        self.validate_trigger_gate(expr)

        if not isinstance(expr.trigger, Trigger):
            raise TypeError(
                f"PostgresDropTriggerStatement.trigger must be a Trigger, "
                f"got {type(expr.trigger).__name__}"
            )
        if expr.table is None:
            raise ValueError(
                "DROP TRIGGER requires a table: PostgreSQL's grammar is "
                "'DROP TRIGGER [ IF EXISTS ] name ON table_name', so a "
                "trigger-only drop is not renderable. Pass table=<Table>."
            )
        if not isinstance(expr.table, Table):
            raise TypeError(
                f"PostgresDropTriggerStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )

        parts = ["DROP TRIGGER"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(expr.trigger.to_sql()[0])
        parts.append("ON")
        parts.append(expr.table.to_sql()[0])
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()
