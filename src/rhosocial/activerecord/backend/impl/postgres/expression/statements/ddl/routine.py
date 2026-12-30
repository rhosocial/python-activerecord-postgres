# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/routine.py
"""
PostgreSQL DDL expressions: FUNCTION and AGGREGATE routines.

PostgreSQL Documentation:
- CREATE FUNCTION: https://www.postgresql.org/docs/current/sql-createfunction.html
- DROP FUNCTION:   https://www.postgresql.org/docs/current/sql-dropfunction.html
- CREATE AGGREGATE: https://www.postgresql.org/docs/current/sql-createaggregate.html
- DROP AGGREGATE:   https://www.postgresql.org/docs/current/sql-dropaggregate.html

Version Requirements:
- CREATE/DROP FUNCTION: PostgreSQL 9.6+
- CREATE/DROP AGGREGATE: PostgreSQL 9.6+

Note: CREATE/DROP PROCEDURE is covered by the existing
``PostgresStoredProcedureMixin``; this module covers FUNCTION and AGGREGATE.

Function characteristics
========================
``CREATE FUNCTION`` carries a block of optional attributes after ``RETURNS``
(``sql-createfunction.html``)::

    { IMMUTABLE | STABLE | VOLATILE }
    { [ EXTERNAL ] SECURITY INVOKER | DEFINER }
    PARALLEL { UNSAFE | RESTRICTED | SAFE }
    { CALLED ON NULL INPUT | RETURNS NULL ON NULL INPUT | STRICT }
    COST execution_cost
    ROWS result_rows
    SET configuration_parameter { TO value | = value | FROM CURRENT }

None of them is SQL-standard: the standard's ``CREATE FUNCTION`` has no
volatility or parallel-safety clause, and the backends that come closest spell
the idea with a different vocabulary of their own (MySQL's ``DETERMINISTIC`` /
``NO SQL`` / ``READS SQL DATA``). A field none of them could format cannot
live on a core node: every caller of every backend would then be refused for it,
so the attributes live here, on the PostgreSQL-owned statement, rather than
widening core's portable ``CreateFunctionStatement``.

Every attribute is a closed vocabulary declared as an enum
(:class:`PostgresFunctionVolatility`, :class:`PostgresFunctionNullInput`,
:class:`PostgresFunctionParallel`, :class:`PostgresFunctionSecurity`) and
resolved at construction: a caller cannot hand an arbitrary word to the
formatter. ``SET search_path`` is a list of schema names, validated at
construction, formatted as ``SET search_path = "a", "b"``.
"""

from enum import Enum
from typing import List, Optional, Sequence, Tuple, Union, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.statements.executable import DDLStatement

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


__all__ = [
    "PostgresCreateFunctionDdlStatement",
    "PostgresDropFunctionDdlStatement",
    "PostgresCreateAggregateDdlStatement",
    "PostgresDropAggregateDdlStatement",
    "PostgresFunctionNullInput",
    "PostgresFunctionParallel",
    "PostgresFunctionSecurity",
    "PostgresFunctionVolatility",
]


class PostgresFunctionVolatility(str, Enum):
    """``IMMUTABLE | STABLE | VOLATILE`` -- how a function's result may vary.

    The member's word *is* the SQL keyword; see :class:`PostgresIndexType` for
    why ``__str__`` is pinned to ``str.__str__``.
    """

    __str__ = str.__str__

    VOLATILE = "VOLATILE"
    STABLE = "STABLE"
    IMMUTABLE = "IMMUTABLE"

    @classmethod
    def normalize(
        cls, value: Union[str, "PostgresFunctionVolatility"]
    ) -> "PostgresFunctionVolatility":
        """Resolve a member or a case-variant keyword, or refuse by vocabulary.

        Raises:
            ValueError: *value* is not one of the three keywords.
        """
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(
                f"Unsupported function volatility {value!r}; expected one of: "
                f"{', '.join(member.value for member in cls)}"
            )
        try:
            return cls(value.strip().upper())
        except ValueError:
            raise ValueError(
                f"Unsupported function volatility {value!r}; expected one of: "
                f"{', '.join(member.value for member in cls)}"
            ) from None


class PostgresFunctionNullInput(str, Enum):
    """The one null-input fact, in its two spellings.

    ``STRICT`` and ``RETURNS NULL ON NULL INPUT`` are synonyms in PostgreSQL --
    ``STRICT`` is formatted, because it is the shorter and the one the
    documentation prefers. ``CALLED ON NULL INPUT`` is the default; naming it
    explicitly formats the clause, since the caller asked for it.
    """

    __str__ = str.__str__

    STRICT = "STRICT"
    CALLED_ON_NULL_INPUT = "CALLED ON NULL INPUT"

    @classmethod
    def normalize(
        cls, value: Union[str, "PostgresFunctionNullInput"]
    ) -> "PostgresFunctionNullInput":
        """Resolve a member or a spelling, or refuse by vocabulary.

        Raises:
            ValueError: *value* is none of the accepted spellings.
        """
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(
                f"Unsupported function null-input behaviour {value!r}; expected "
                f"one of: STRICT, RETURNS NULL ON NULL INPUT, CALLED ON NULL INPUT"
            )
        candidate = " ".join(value.strip().upper().split())
        if candidate == "RETURNS NULL ON NULL INPUT":
            return cls.STRICT
        try:
            return cls(candidate)
        except ValueError:
            raise ValueError(
                f"Unsupported function null-input behaviour {value!r}; expected "
                f"one of: STRICT, RETURNS NULL ON NULL INPUT, CALLED ON NULL INPUT"
            ) from None


class PostgresFunctionParallel(str, Enum):
    """``PARALLEL UNSAFE | RESTRICTED | SAFE`` -- plan-time parallel safety."""

    __str__ = str.__str__

    UNSAFE = "UNSAFE"
    RESTRICTED = "RESTRICTED"
    SAFE = "SAFE"

    @classmethod
    def normalize(cls, value: Union[str, "PostgresFunctionParallel"]) -> "PostgresFunctionParallel":
        """Resolve a member or a case-variant keyword, or refuse by vocabulary.

        Raises:
            ValueError: *value* is not one of the three keywords.
        """
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(
                f"Unsupported function parallel safety {value!r}; expected one of: "
                f"{', '.join(member.value for member in cls)}"
            )
        try:
            return cls(value.strip().upper())
        except ValueError:
            raise ValueError(
                f"Unsupported function parallel safety {value!r}; expected one of: "
                f"{', '.join(member.value for member in cls)}"
            ) from None


class PostgresFunctionSecurity(str, Enum):
    """``SECURITY DEFINER | INVOKER`` -- whose privileges the body runs with."""

    __str__ = str.__str__

    DEFINER = "DEFINER"
    INVOKER = "INVOKER"

    @classmethod
    def normalize(cls, value: Union[str, "PostgresFunctionSecurity"]) -> "PostgresFunctionSecurity":
        """Resolve a member or a case-variant keyword, or refuse by vocabulary.

        ``"SECURITY DEFINER"`` is accepted as an alias for ``"DEFINER"``, because
        that is how the clause is written in the documentation.

        Raises:
            ValueError: *value* is not DEFINER or INVOKER.
        """
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(
                f"Unsupported function security {value!r}; expected DEFINER or INVOKER"
            )
        candidate = " ".join(value.strip().upper().split())
        words = candidate.split(" ")
        if len(words) == 2 and words[0] == "SECURITY":
            words = words[1:]
        if len(words) != 1:
            raise ValueError(
                f"Unsupported function security {value!r}; expected DEFINER or INVOKER"
            )
        candidate = words[0]
        try:
            return cls(candidate)
        except ValueError:
            raise ValueError(
                f"Unsupported function security {value!r}; expected DEFINER or INVOKER"
            ) from None


class PostgresCreateFunctionDdlStatement(DDLStatement):
    """PostgreSQL CREATE FUNCTION statement expression.

    Attributes:
        name: Name of the function.
        args: Optional list of argument declarations (e.g. ``["a integer"]``
            or ``[]`` for no arguments).
        returns: Return type (required for functions that return a value).
        language: Procedural language (default ``plpgsql``).
        body: Function body (between the ``$$`` dollar-quoting delimiters).
        schema: Optional schema for the function.
        or_replace: Add ``OR REPLACE``.
        security: :class:`PostgresFunctionSecurity` member, or its ``DEFINER`` /
            ``INVOKER`` keyword.
        cost: Estimated execution cost (optional).
        rows: Estimated rows returned (optional).
        strict: Legacy spelling of ``null_input=STRICT``. Mutually exclusive
            with ``null_input``.
        volatility: :class:`PostgresFunctionVolatility` member, or its keyword.
            Formatted as ``IMMUTABLE`` / ``STABLE`` / ``VOLATILE``.
        null_input: :class:`PostgresFunctionNullInput` member, or its keyword.
            ``STRICT`` formats ``STRICT`` (the same clause as ``RETURNS NULL ON
            NULL INPUT``); ``CALLED ON NULL INPUT`` formats the explicit
            default.
        parallel: :class:`PostgresFunctionParallel` member, or its keyword.
            Formatted as ``PARALLEL SAFE`` / ``PARALLEL RESTRICTED`` /
            ``PARALLEL UNSAFE``.
        search_path: Schema names for ``SET search_path = ...``. Each entry is
            quoted as an identifier; ``"$user"`` stays the special token it
            spells. ``None`` formats no ``SET`` clause.

    Raises:
        ValueError: an attribute is outside its closed vocabulary, ``strict`` and
            ``null_input`` were both given, or ``search_path`` is empty, is a bare
            string, or carries a separator character (``,``) or a quote.
        TypeError: ``search_path`` is not a sequence of names.
    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        return_type: str,
        body: str,
        schema: Optional[str] = None,
        args: Optional[List[str]] = None,
        language: str = "plpgsql",
        or_replace: bool = False,
        security: Optional[Union[str, PostgresFunctionSecurity]] = None,
        cost: Optional[float] = None,
        rows: Optional[int] = None,
        strict: bool = False,
        volatility: Optional[Union[str, PostgresFunctionVolatility]] = None,
        null_input: Optional[Union[str, PostgresFunctionNullInput]] = None,
        parallel: Optional[Union[str, PostgresFunctionParallel]] = None,
        search_path: Optional[Sequence[str]] = None,
    ):
        super().__init__(dialect)
        # One fact, one source: ``strict`` and ``null_input`` are two spellings
        # of the same clause, so naming both is refused here rather than
        # resolved later by whichever branch the formatter reaches first.
        self.require_exclusive_options(strict, null_input is not None, "strict", "null_input")
        self.name = name
        self.schema = schema
        self.return_type = return_type
        self.args = args or []
        self.body = body
        self.language = language
        self.or_replace = or_replace
        self.security = (
            PostgresFunctionSecurity.normalize(security) if security is not None else None
        )
        self.cost = cost
        self.rows = rows
        self.strict = strict
        self.volatility = (
            PostgresFunctionVolatility.normalize(volatility) if volatility is not None else None
        )
        self.null_input = (
            PostgresFunctionNullInput.normalize(null_input) if null_input is not None else None
        )
        self.parallel = (
            PostgresFunctionParallel.normalize(parallel) if parallel is not None else None
        )
        self.search_path = self.normalize_search_path(search_path)

    @staticmethod
    def normalize_search_path(search_path: Optional[Sequence[str]]) -> Optional[Tuple[str, ...]]:
        """Validate a ``SET search_path`` list at construction.

        The clause is ``SET search_path = "a", "b"``: the entries are separated
        by commas and each is quoted as an identifier, so an entry carrying a
        comma or a quote would silently change the meaning of the clause. A
        one-element sequence is still a sequence; a bare string is refused
        rather than read as a name.

        Args:
            search_path: Schema names, ``None`` for no clause.

        Returns:
            The validated names as a tuple, or ``None``.

        Raises:
            TypeError: *search_path* is a bare string or not a sequence.
            ValueError: the list is empty, or an entry is empty or carries a
                separator character.
        """
        if search_path is None:
            return None
        if isinstance(search_path, (str, bytes)):
            raise TypeError(
                "search_path must be a sequence of schema names, not a single "
                "string: pass ['public'] for one schema."
            )
        try:
            entries = tuple(search_path)
        except TypeError:
            raise TypeError(
                f"search_path must be a sequence of schema names, got "
                f"{type(search_path).__name__}"
            ) from None
        if not entries:
            raise ValueError("search_path must name at least one schema, or be None")
        for entry in entries:
            if not isinstance(entry, str) or not entry.strip():
                raise ValueError(f"search_path entries must be non-empty strings, got {entry!r}")
            if any(char in entry for char in (",", '"', "'", "=", "\n", "\r")):
                raise ValueError(
                    f"search_path entry {entry!r} carries a character that would "
                    f"change the clause; pass the schema name alone"
                )
        return entries

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_create_function_ddl_statement"


class PostgresDropFunctionDdlStatement(DDLStatement):
    """PostgreSQL DROP FUNCTION statement expression.

    Attributes:
        name: Name of the function to drop.
        schema: Optional schema for the function.
        args: Optional argument type list used for overload resolution
            (e.g. ``["integer"]``).
        if_exists: When True, add ``IF EXISTS``.
        cascade: When True, add ``CASCADE``.
        restrict: When True, add ``RESTRICT``. Mutually exclusive with
            ``cascade``.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        args: Optional[List[str]] = None,
        if_exists: bool = False,
        cascade: bool = False,
        restrict: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.args = args or []
        self.if_exists = if_exists
        self.cascade = cascade
        self.restrict = restrict

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_drop_function_ddl_statement"


class PostgresCreateAggregateDdlStatement(DDLStatement):
    """PostgreSQL CREATE AGGREGATE statement expression (minimal).

    Attributes:
        name: Name of the aggregate.
        sfunc: State transition function name.
        stype: State data type.
        schema: Optional schema for the aggregate.
        finalfunc: Optional final function name.
        initcond: Optional initial condition value.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        sfunc: str,
        stype: str,
        schema: Optional[str] = None,
        finalfunc: Optional[str] = None,
        initcond: Optional[str] = None,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.sfunc = sfunc
        self.stype = stype
        self.finalfunc = finalfunc
        self.initcond = initcond

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_create_aggregate_ddl_statement"


class PostgresDropAggregateDdlStatement(DDLStatement):
    """PostgreSQL DROP AGGREGATE statement expression.

    Attributes:
        name: Name of the aggregate to drop.
        arg_type: Aggregated argument type (needed to identify the
            aggregate, e.g. ``integer``).
        schema: Optional schema for the aggregate.
        if_exists: When True, add ``IF EXISTS``.
        cascade: When True, add ``CASCADE``.
        restrict: When True, add ``RESTRICT``. Mutually exclusive with
            ``cascade``.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        arg_type: str,
        schema: Optional[str] = None,
        if_exists: bool = False,
        cascade: bool = False,
        restrict: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.arg_type = arg_type
        self.schema = schema
        self.if_exists = if_exists
        self.cascade = cascade
        self.restrict = restrict

    @property
    def format_method(self) -> str:
        """The dialect formatting method that formats this expression."""
        return "format_drop_aggregate_ddl_statement"
