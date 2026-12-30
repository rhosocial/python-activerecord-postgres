# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/routine.py
"""PostgreSQL FUNCTION / AGGREGATE DDL implementation.

Implements CREATE/DROP FUNCTION and CREATE/DROP AGGREGATE formatting for
the postgres dialect. (CREATE/DROP PROCEDURE lives in the existing
``PostgresStoredProcedureMixin``.)

Version Requirements:
- CREATE/DROP FUNCTION: PostgreSQL 9.6+
- CREATE/DROP AGGREGATE: PostgreSQL 9.6+
"""

from typing import List, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.dialect.mixins.ddl_routine import FunctionMixin
from rhosocial.activerecord.backend.expression.objects import Function

if TYPE_CHECKING:
    from ...expression.statements.ddl.routine import (
        PostgresCreateAggregateDdlStatement,
        PostgresCreateFunctionDdlStatement,
        PostgresDropAggregateDdlStatement,
        PostgresDropFunctionDdlStatement,
    )
    from rhosocial.activerecord.backend.expression.statements import (
        CreateFunctionStatement,
        DropFunctionStatement,
    )


class PostgresRoutineMixin:
    """PostgreSQL FUNCTION / AGGREGATE DDL implementation.

    Two spellings of each statement live in this backend and they are not the
    same thing. ``PostgresCreateFunctionDdlStatement`` and
    ``PostgresDropFunctionDdlStatement`` are the PostgreSQL-owned ones, with the
    richer option set (``VOLATILITY``, ``STRICT`` / ``CALLED ON NULL INPUT``,
    ``SECURITY``, ``PARALLEL``, ``COST``, ``ROWS``, ``SET search_path``) formatted
    by :meth:`format_create_function_ddl_statement` below. Core's own
    ``CreateFunctionStatement`` / ``DropFunctionStatement`` carry the portable
    SQL/PSM subset, and are formatted by delegating to core's ``FunctionMixin``.

    Both are needed: :class:`PostgresDialect` declares ``CreateRoutineSupport``
    and ``DropRoutineSupport`` in its base list, and a ``runtime_checkable``
    protocol is satisfied by its own ``...`` bodies. With no implementation
    anywhere, ``CreateFunctionStatement(...).to_sql()`` called the stub and
    returned ``None``, and ``supports_function()`` returned ``None`` too -- both
    read as falsy to every caller, and neither raised. The switches and the two
    delegating formatters below are what make that declaration true.
    """

    # ------------------------------------------------------------------ #
    # Support switches
    # ------------------------------------------------------------------ #
    #: This module aggregates independent members; it answers no single question.
    __capability_kind__ = "container"

    def supports_function_ddl(self) -> bool:
        """CREATE/DROP FUNCTION require PostgreSQL 9.6+."""
        return self.version_at_least((9, 6, 0))

    def supports_aggregate_ddl(self) -> bool:
        """CREATE/DROP AGGREGATE require PostgreSQL 9.6+."""
        return self.version_at_least((9, 6, 0))

    def supports_function(self) -> bool:
        """PostgreSQL has user-defined functions.

        Unconditional. ``CREATE FUNCTION`` predates every version this backend
        targets; :meth:`supports_function_ddl` gates the *tracked* form, not the
        statement, and reporting ``False`` here would make
        ``isinstance(dialect, CreateRoutineSupport)``-style checks pass while
        every function statement raised.
        """
        return True

    def supports_create_function(self) -> bool:
        """Whether CREATE FUNCTION is supported.

        Tied to :meth:`supports_function_ddl` so the two cannot disagree: the
        core formatter asks this before emitting anything.
        """
        return self.supports_function_ddl()

    def supports_drop_function(self) -> bool:
        """Whether DROP FUNCTION is supported. Same gate as CREATE."""
        return self.supports_function_ddl()

    def supports_function_or_replace(self) -> bool:
        """Whether CREATE OR REPLACE FUNCTION is supported."""
        return self.supports_function_ddl()

    def supports_function_parameters(self) -> bool:
        """Whether a named parameter list is supported."""
        return self.supports_function_ddl()

    def supports_drop_function_if_exists(self) -> bool:
        """Whether DROP FUNCTION IF EXISTS is supported."""
        return self.supports_function_ddl()

    def supports_drop_function_cascade(self) -> bool:
        """Whether DROP FUNCTION CASCADE is supported."""
        return self.supports_function_ddl()

    def supports_drop_function_restrict(self) -> bool:
        """Whether DROP FUNCTION RESTRICT is supported.

        ``RESTRICT`` is the default behavior and is accepted by every version
        this backend claims; the statement itself is gated on
        :meth:`supports_function_ddl`, so the answer follows that gate.
        """
        return self.supports_function_ddl()

    # ------------------------------------------------------------------ #
    # One-check validators mirroring core's CreateRoutineMixin /
    # DropRoutineMixin. Each returns True or raises the same
    # UnsupportedFeatureError as core; the probes are the backend answers
    # above.
    # ------------------------------------------------------------------ #
    def validate_create_function_supported(self, expr: "CreateFunctionStatement") -> bool:
        """One check: user-defined functions are supported. Returns True or raises."""
        if not self.supports_function():
            raise UnsupportedFeatureError(self.name, "functions")
        return True

    def validate_create_function_or_replace_supported(self, expr: "CreateFunctionStatement") -> bool:
        """One check: CREATE OR REPLACE FUNCTION is supported. Returns True or raises."""
        if expr.or_replace and not self.supports_function_or_replace():
            raise UnsupportedFeatureError(
                self.name, "CREATE OR REPLACE FUNCTION",
                f"{self.name} does not support CREATE OR REPLACE FUNCTION."
            )
        return True

    def validate_create_function_parameters_supported(self, expr: "CreateFunctionStatement") -> bool:
        """One check: CREATE FUNCTION parameter lists are supported. Returns True or raises."""
        if expr.parameters and not self.supports_function_parameters():
            raise UnsupportedFeatureError(
                self.name, "CREATE FUNCTION parameters",
                f"{self.name} does not support CREATE FUNCTION parameters."
            )
        return True

    def validate_drop_function_supported(self, expr: "DropFunctionStatement") -> bool:
        """One check: the dialect has functions to drop. Returns True or raises."""
        if not self.supports_function():
            raise UnsupportedFeatureError(self.name, "functions")
        return True

    def validate_drop_function_if_exists_supported(self, expr: "DropFunctionStatement") -> bool:
        """One check: DROP FUNCTION IF EXISTS is supported. Returns True or raises."""
        if expr.if_exists and not self.supports_drop_function_if_exists():
            raise UnsupportedFeatureError(
                self.name, "DROP FUNCTION IF EXISTS",
                f"{self.name} does not support DROP FUNCTION IF EXISTS."
            )
        return True

    def validate_drop_function_cascade_supported(self, expr: "DropFunctionStatement") -> bool:
        """One check: DROP FUNCTION CASCADE is supported. Returns True or raises."""
        if expr.cascade and not self.supports_drop_function_cascade():
            raise UnsupportedFeatureError(
                self.name, "DROP FUNCTION CASCADE",
                f"{self.name} does not support DROP FUNCTION CASCADE."
            )
        return True

    def validate_drop_function_restrict_supported(self, expr: "DropFunctionStatement") -> bool:
        """One check: DROP FUNCTION RESTRICT is supported. Returns True or raises."""
        if expr.restrict and not self.supports_drop_function_restrict():
            raise UnsupportedFeatureError(
                self.name, "DROP FUNCTION RESTRICT",
                f"{self.name} does not support DROP FUNCTION RESTRICT."
            )
        return True

    # ------------------------------------------------------------------ #
    # Core's portable CREATE/DROP FUNCTION
    # ------------------------------------------------------------------ #
    def format_create_function_statement(
        self, expr: "CreateFunctionStatement"
    ) -> Tuple[str, tuple]:
        """Format core's ``CreateFunctionStatement``.

        Delegates to core's formatter instead of restating it, so the object-kind
        check and the parameter validation stay in one place -- core is where
        that logic lives, and a second copy here would be free to drift.

        Args:
            expr: Core's :class:`CreateFunctionStatement`, holding a
                :class:`~...expression.objects.Function` rather than a bare name.

        Returns:
            A ``(sql, params)`` tuple; ``params`` is empty, because a function
            body is DDL and carries no bind parameters.

        Raises:
            TypeError: ``expr.function`` is not a ``Function``.
            UnsupportedFeatureError: The configured PostgreSQL version predates
                9.6, so this backend does not claim CREATE FUNCTION.
        """
        if not isinstance(expr.function, Function):
            raise TypeError(
                f"CreateFunctionStatement.function must be a Function, "
                f"got {type(expr.function).__name__}"
            )
        return FunctionMixin.format_create_function_statement(self, expr)

    def format_drop_function_statement(
        self, expr: "DropFunctionStatement"
    ) -> Tuple[str, tuple]:
        """Format core's ``DropFunctionStatement``.

        Delegates to core's formatter for the reason given on
        :meth:`format_create_function_statement`.

        Raises:
            TypeError: ``expr.function`` is not a ``Function``.
            UnsupportedFeatureError: The configured PostgreSQL version predates
                9.6, so this backend does not claim DROP FUNCTION.
        """
        if not isinstance(expr.function, Function):
            raise TypeError(
                f"DropFunctionStatement.function must be a Function, "
                f"got {type(expr.function).__name__}"
            )
        return FunctionMixin.format_drop_function_statement(self, expr)

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def _format_routine_ref(
        self,
        schema: Optional[str],
        name: str,
    ) -> str:
        """Format the routine a CREATE/DROP statement names.

        Args:
            schema: The routine's schema, or ``None`` for the default one.
            name: The routine's unqualified name.

        Returns:
            The quoted, optionally schema-qualified identifier.
        """
        sql, _ = self.format_function_object(
            Function(self, name, schema_name=schema)
        )
        return sql

    # ------------------------------------------------------------------ #
    # CREATE FUNCTION
    # ------------------------------------------------------------------ #
    def format_create_function_ddl_statement(
        self, expr: "PostgresCreateFunctionDdlStatement"
    ) -> Tuple[str, tuple]:
        """Format a CREATE FUNCTION statement (PostgreSQL-specific).

        Formats the optional attributes after ``RETURNS`` in the order the
        PostgreSQL synopsis lists them: volatility, null-input behaviour,
        security, parallel safety, cost, rows, ``SET search_path``. ``LANGUAGE``
        and the dollar-quoted ``AS`` body follow, as before.

        Every attribute value is a validated value object collected at
        construction (:class:`PostgresFunctionVolatility`,
        :class:`PostgresFunctionNullInput`, :class:`PostgresFunctionParallel`,
        :class:`PostgresFunctionSecurity`), so nothing here has to decide what a
        caller meant by a word; the dialect's only question is the version gate,
        which ``supports_function_ddl()`` answers -- and every attribute above
        exists on every version this backend claims (9.6+).

        Args:
            expr: :class:`PostgresCreateFunctionDdlStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.

        """
        if not self.supports_function_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE FUNCTION",
                suggestion="requires PostgreSQL 9.6+",
            )

        replace = "OR REPLACE " if expr.or_replace else ""
        base = (
            f"CREATE {replace}FUNCTION "
            f"{self._format_routine_ref(expr.schema, expr.name)}"
        )
        args = ", ".join(expr.args) if expr.args else ""
        parts: List[str] = [f"{base}({args})"]
        from rhosocial.activerecord.backend.expression.types import DataType

        return_type_sql, _ = DataType.as_type(self, expr.return_type).to_sql()
        parts.append(f"RETURNS {return_type_sql}")
        # The attributes below are a set: PostgreSQL accepts them in any order
        # after RETURNS, so they are emitted in the documentation's order.
        if expr.volatility is not None:
            parts.append(expr.volatility.value)
        if expr.strict:
            parts.append("STRICT")
        elif expr.null_input is not None:
            parts.append(expr.null_input.value)
        if expr.security is not None:
            parts.append(f"SECURITY {expr.security.value}")
        if expr.parallel is not None:
            parts.append(f"PARALLEL {expr.parallel.value}")
        if expr.cost is not None:
            parts.append(f"COST {expr.cost}")
        if expr.rows is not None:
            parts.append(f"ROWS {expr.rows}")
        if expr.search_path is not None:
            schemas = ", ".join(
                self.format_identifier(schema) for schema in expr.search_path
            )
            parts.append(f"SET search_path = {schemas}")
        parts.append(f"LANGUAGE {expr.language}")
        parts.append(f"AS $$ {expr.body} $$")
        return " ".join(parts), ()

    # ------------------------------------------------------------------ #
    # DROP FUNCTION
    # ------------------------------------------------------------------ #
    def format_drop_function_ddl_statement(
        self, expr: "PostgresDropFunctionDdlStatement"
    ) -> Tuple[str, tuple]:
        """Format a DROP FUNCTION statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresDropFunctionDdlStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.
            ValueError: if both ``cascade`` and ``restrict`` are True.

        """
        if not self.supports_function_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "DROP FUNCTION",
                suggestion="requires PostgreSQL 9.6+",
            )
        if expr.cascade and expr.restrict:
            raise ValueError(
                "DROP FUNCTION: CASCADE and RESTRICT are mutually exclusive"
            )
        parts: List[str] = ["DROP FUNCTION"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(self._format_routine_ref(expr.schema, expr.name))
        if expr.args:
            parts.append("(" + ", ".join(expr.args) + ")")
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()

    # ------------------------------------------------------------------ #
    # CREATE AGGREGATE
    # ------------------------------------------------------------------ #
    def format_create_aggregate_ddl_statement(
        self, expr: "PostgresCreateAggregateDdlStatement"
    ) -> Tuple[str, tuple]:
        """Format a CREATE AGGREGATE statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresCreateAggregateDdlStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.

        """
        if not self.supports_aggregate_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE AGGREGATE",
                suggestion="requires PostgreSQL 9.6+",
            )
        base = (
            f"CREATE AGGREGATE "
            f"{self._format_routine_ref(expr.schema, expr.name)}"
        )
        from rhosocial.activerecord.backend.expression.types import DataType

        stype_sql, _ = DataType.as_type(self, expr.stype).to_sql()
        options = [f"SFUNC={expr.sfunc}", f"STYPE={stype_sql}"]
        if expr.finalfunc:
            options.append(f"FINALFUNC={expr.finalfunc}")
        if expr.initcond is not None:
            options.append(f"INITCOND={expr.initcond}")
        return f"{base} ({', '.join(options)})", ()

    # ------------------------------------------------------------------ #
    # DROP AGGREGATE
    # ------------------------------------------------------------------ #
    def format_drop_aggregate_ddl_statement(
        self, expr: "PostgresDropAggregateDdlStatement"
    ) -> Tuple[str, tuple]:
        """Format a DROP AGGREGATE statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresDropAggregateDdlStatement`.

        Returns:
            Tuple of (string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.
            ValueError: if both ``cascade`` and ``restrict`` are True.

        """
        if not self.supports_aggregate_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "DROP AGGREGATE",
                suggestion="requires PostgreSQL 9.6+",
            )
        if expr.cascade and expr.restrict:
            raise ValueError(
                "DROP AGGREGATE: CASCADE and RESTRICT are mutually exclusive"
            )
        parts: List[str] = ["DROP AGGREGATE"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(self._format_routine_ref(expr.schema, expr.name))
        parts.append(f"({expr.arg_type})")
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()