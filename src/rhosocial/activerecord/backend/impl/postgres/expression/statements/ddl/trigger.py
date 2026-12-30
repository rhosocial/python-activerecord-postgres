# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/trigger.py
"""PostgreSQL trigger statements: the two clauses core's nodes cannot spell.

PostgreSQL Documentation:
- CREATE TRIGGER: https://www.postgresql.org/docs/current/sql-createtrigger.html
- DROP TRIGGER:   https://www.postgresql.org/docs/current/sql-droptrigger.html

Version Requirements:
- CREATE TRIGGER: every version this backend claims (9.6+)
- CREATE OR REPLACE TRIGGER: PostgreSQL 14+
- ``EXECUTE FUNCTION ... ( arguments )``: every version (``EXECUTE PROCEDURE``
  was the pre-11 spelling; it is not offered, because it is deprecated everywhere
  and wrong nowhere this backend targets)
- DROP TRIGGER IF EXISTS: every version

What core's nodes do not carry
==============================
Core's ``CreateTriggerStatement`` is the SQL:1999 shape: it has no
``OR REPLACE`` (the standard has no such clause), and its function position is
a bare :class:`~...expression.objects.Function` name, so the ``(...)`` argument
list a PostgreSQL trigger passes to the function cannot be expressed.

Core's ``DropTriggerStatement`` treats the table as optional, which PostgreSQL's
grammar does not: its synopsis is ``DROP TRIGGER [ IF EXISTS ] name ON
table_name [ CASCADE | RESTRICT ]``. A trigger-only drop formats, and the server
rejects it.

Both facts are PostgreSQL-only spellings, so the classes below derive core's
nodes and add them. That is the documented "derive" option of the
expression-dialect contract: the derived class brings its own formatter entry
(``format_postgres_create_trigger_statement`` /
``format_postgres_drop_trigger_statement``), because enlarging the core
parameter list would leave every other backend holding a field it cannot
format.
"""

from typing import List, Optional, Sequence, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression
from rhosocial.activerecord.backend.expression.objects import Function, Table
from rhosocial.activerecord.backend.expression.objects.trigger import Trigger
from rhosocial.activerecord.backend.expression.statements.ddl_trigger import (
    CreateTriggerStatement,
    DropTriggerStatement,
    TriggerEvent,
    TriggerLevel,
    TriggerTiming,
)

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.dialect import SQLDialectBase
    from rhosocial.activerecord.backend.expression.bases.bases import SQLPredicate


__all__ = [
    "PostgresCreateTriggerStatement",
    "PostgresDropTriggerStatement",
]


class PostgresCreateTriggerStatement(CreateTriggerStatement):
    """A PostgreSQL ``CREATE [ OR REPLACE ] TRIGGER`` statement.

    Derives core's node and adds the two PostgreSQL-only facts:

    * ``or_replace`` -- ``CREATE OR REPLACE TRIGGER`` (PostgreSQL 14+). It is a
      different clause from ``CREATE TRIGGER IF NOT EXISTS``, which PostgreSQL
      has never had; :class:`PostgresDialect` therefore refuses the latter and
      gates this one on ``supports_trigger_or_replace()``.
    * ``execute_arguments`` -- the ``(...)`` list formatted as ``EXECUTE FUNCTION
      fn('a', 'b')``. PostgreSQL requires these to be string constants, so each
      is validated as a string at construction and formatted as an escaped
      literal; there is no bind-parameter form in a DDL statement.

    Attributes:
        or_replace: When True, add ``OR REPLACE`` (PostgreSQL 14+).
        execute_arguments: Literal strings passed to the trigger function.

    Raises:
        TypeError: ``execute_arguments`` is a bare string, or not a sequence.
        ValueError: an argument is not a string; ``execute_arguments`` was given
            together with a ``body`` (a body trigger executes no function).

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> from rhosocial.activerecord.backend.expression.objects import Function, Table, Trigger
        >>> from rhosocial.activerecord.backend.expression.statements import (
        ...     TriggerEvent, TriggerTiming,
        ... )
        >>> d = PostgresDialect((16, 0, 0))
        >>> PostgresCreateTriggerStatement(
        ...     d,
        ...     trigger=Trigger(d, "audit_row"),
        ...     table=Table(d, "orders"),
        ...     timing=TriggerTiming.AFTER,
        ...     events=[TriggerEvent.INSERT],
        ...     function=Function(d, "log_change"),
        ...     or_replace=True,
        ...     execute_arguments=["orders", "cms"],
        ... ).to_sql()[0]
        'CREATE OR REPLACE TRIGGER "audit_row" AFTER INSERT ON "orders" '
        "FOR EACH ROW EXECUTE FUNCTION \"log_change\"('orders', 'cms')"
    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        trigger: "Trigger",
        table: "Table",
        timing: TriggerTiming,
        events: List[TriggerEvent],
        function: Optional["Function"],
        level: TriggerLevel = TriggerLevel.ROW,
        condition: Optional["SQLPredicate"] = None,
        update_columns: Optional[List[str]] = None,
        referencing: Optional[str] = None,
        if_not_exists: bool = False,
        body: Optional[List[BaseExpression]] = None,
        *,
        or_replace: bool = False,
        execute_arguments: Optional[Sequence[str]] = None,
    ):
        super().__init__(
            dialect,
            trigger=trigger,
            table=table,
            timing=timing,
            events=events,
            function=function,
            level=level,
            condition=condition,
            update_columns=update_columns,
            referencing=referencing,
            if_not_exists=if_not_exists,
            body=body,
        )
        if body is not None and execute_arguments:
            raise ValueError(
                "execute_arguments belong to a function-executing trigger; a "
                "trigger carrying its own statements (body) calls no function"
            )
        self.or_replace = or_replace
        self.execute_arguments = self.normalize_execute_arguments(execute_arguments)

    @staticmethod
    def normalize_execute_arguments(
        execute_arguments: Optional[Sequence[str]],
    ) -> Tuple[str, ...]:
        """Validate the trigger function's argument list at construction.

        PostgreSQL takes literal string constants here, so a non-string is a
        caller error rather than something to stringify; a bare string is
        refused because ``"abc"`` and ``["abc"]`` would otherwise be
        indistinguishable at the call site.

        Args:
            execute_arguments: The arguments, ``None`` for an empty list.

        Returns:
            The validated arguments as a tuple.

        Raises:
            TypeError: *execute_arguments* is a bare string, or not a sequence.
            ValueError: an entry is not a string.
        """
        if execute_arguments is None:
            return ()
        if isinstance(execute_arguments, (str, bytes)):
            raise TypeError(
                "execute_arguments must be a sequence of strings, not a single "
                "string: pass ['arg'] for one argument."
            )
        try:
            arguments = tuple(execute_arguments)
        except TypeError:
            raise TypeError(
                f"execute_arguments must be a sequence of strings, got "
                f"{type(execute_arguments).__name__}"
            ) from None
        for argument in arguments:
            if not isinstance(argument, str):
                raise ValueError(
                    f"execute_arguments must be strings: PostgreSQL takes literal "
                    f"string constants, got {type(argument).__name__}"
                )
        return arguments

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_postgres_create_trigger_statement"


class PostgresDropTriggerStatement(DropTriggerStatement):
    """A PostgreSQL ``DROP TRIGGER`` statement.

    Derives core's node and adds the two PostgreSQL-only facts:

    * the table is **required** — ``DROP TRIGGER name ON table_name`` is the only
      form the server accepts, so a node without one is refused by name at
      format time rather than emitted as an ungrammatical statement;
    * ``cascade`` / ``restrict`` — the trailing conflict clause (mutually
      exclusive, refused at construction when both are asked for).

    Attributes:
        cascade: When True, add ``CASCADE``.
        restrict: When True, add ``RESTRICT``. Mutually exclusive with ``cascade``.

    Raises:
        ValueError: ``cascade`` and ``restrict`` were both requested.
    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        trigger: "Trigger",
        table: Optional["Table"] = None,
        if_exists: bool = False,
        *,
        cascade: bool = False,
        restrict: bool = False,
    ):
        super().__init__(dialect, trigger=trigger, table=table, if_exists=if_exists)
        # Two spellings of one clause: asking for both is API misuse, not a
        # capability question, so it is settled here (as DROP FUNCTION does).
        self.require_exclusive_options(cascade, restrict, "cascade", "restrict")
        self.cascade = cascade
        self.restrict = restrict

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_postgres_drop_trigger_statement"
