# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/copy.py
"""Typed PostgreSQL COPY expressions."""

from enum import Enum
from typing import Any, List, Optional, Sequence, Union, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


__all__ = [
    "PostgresCopyFormat",
    "PostgresCopyOnError",
    "PostgresCopyLogVerbosity",
    "PostgresCopyToStatement",
    "PostgresCopyFromStatement",
]


class PostgresCopyFormat(str, Enum):
    #: A member *is* the word it carries, so ``str()`` -- what the artifact
    #: and every f-string spell a closed value with -- names the value rather
    #: than the member (rules §11.3: ``(str, Enum)`` alone is not enough --
    #: ``Enum.__str__`` wins unless it is replaced).
    __str__ = str.__str__
    TEXT = "text"
    CSV = "csv"
    JSON = "json"
    BINARY = "binary"


class PostgresCopyOnError(str, Enum):
    #: A member *is* the word it carries, so ``str()`` -- what the artifact
    #: and every f-string spell a closed value with -- names the value rather
    #: than the member (rules §11.3: ``(str, Enum)`` alone is not enough --
    #: ``Enum.__str__`` wins unless it is replaced).
    __str__ = str.__str__
    STOP = "stop"
    IGNORE = "ignore"
    SET_NULL = "set_null"


class PostgresCopyLogVerbosity(str, Enum):
    #: A member *is* the word it carries, so ``str()`` -- what the artifact
    #: and every f-string spell a closed value with -- names the value rather
    #: than the member (rules §11.3: ``(str, Enum)`` alone is not enough --
    #: ``Enum.__str__`` wins unless it is replaced).
    __str__ = str.__str__
    DEFAULT = "default"
    VERBOSE = "verbose"
    SILENT = "silent"


CopyHeader = Union[bool, int, str]
CopyColumnSelection = Union[str, Sequence[str]]


def _enum_value(value: Union[str, Enum]) -> str:
    return str(value.value if isinstance(value, Enum) else value)


def _needs_e_prefix(value: Any) -> bool:
    """Whether an option value's SQL literal needs PostgreSQL's ``E''`` prefix.

    The prefix is what tells the server that a doubled backslash is an escape
    rather than a literal, so it is needed exactly when the value carries a
    backslash. That is a fact about the value, and it is read here -- where the
    value arrives -- so the formatter spells what it is told instead of
    inspecting the text it is about to write.
    """
    return isinstance(value, str) and "\\" in value


def _copy_columns(value: Optional[Sequence[str]], name: str) -> Optional[List[str]]:
    if value is None:
        return None
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise TypeError(f"{name} must be a sequence of identifiers")
    columns = list(value)
    if any(not isinstance(column, str) for column in columns):
        raise TypeError(f"{name} must contain only string identifiers")
    return columns


def _copy_force_columns(
    value: Optional[CopyColumnSelection],
) -> Optional[Union[str, List[str]]]:
    if value is None:
        return None
    if isinstance(value, str):
        return "*" if value == "*" else [value]
    if not isinstance(value, Sequence):
        raise TypeError("FORCE column selection must be '*' or a sequence of identifiers")
    columns = list(value)
    if not columns:
        raise ValueError("FORCE column selection must not be empty")
    if any(not isinstance(column, str) for column in columns):
        raise TypeError("FORCE column selection must contain only string identifiers")
    return columns


class PostgresCopyToStatement(BaseExpression):
    """A PostgreSQL 19-safe ``COPY ... TO STDOUT`` expression."""

    def __init__(
        self,
        dialect: "SQLDialectBase",
        table_name: Optional[str] = None,
        query: Optional[BaseExpression] = None,
        *,
        schema: Optional[str] = None,
        columns: Optional[Sequence[str]] = None,
        format: Union[PostgresCopyFormat, str] = PostgresCopyFormat.TEXT,
        header: Optional[CopyHeader] = None,
        null: Optional[str] = None,
        delimiter: Optional[str] = None,
        quote: Optional[str] = None,
        escape: Optional[str] = None,
        force_quote: Optional[CopyColumnSelection] = None,
        force_array: bool = False,
        force_array_false: bool = False,
        partitioned: bool = False,
        is_partitioned: Optional[bool] = None,
    ):
        super().__init__(dialect)
        if table_name is None and query is None:
            raise ValueError("COPY TO requires exactly one table_name or query source")
        if table_name is not None and query is not None:
            raise ValueError("COPY TO accepts either table_name or query, not both")
        if force_array and force_array_false:
            raise ValueError(
                "force_array and force_array_false are mutually exclusive options"
            )
        if query is not None and not isinstance(query, BaseExpression):
            raise TypeError("COPY TO query must be a BaseExpression")
        if is_partitioned is not None:
            if not isinstance(is_partitioned, bool):
                raise TypeError("is_partitioned must be a bool")
            if partitioned and not is_partitioned:
                raise ValueError("partitioned and is_partitioned disagree")
            partitioned = is_partitioned
        self.table_name = table_name
        self.query = query
        self.schema = schema
        self.columns = _copy_columns(columns, "columns")
        self.format = _enum_value(format)
        self.header = header
        self.null = null
        self.delimiter = delimiter
        self.quote = quote
        self.escape = escape
        self.force_quote = _copy_force_columns(force_quote)
        self.force_array = force_array
        self.force_array_false = force_array_false
        self.partitioned = partitioned
        self.is_partitioned = partitioned
        #: Whether each literal option is written with an ``E''`` prefix.
        #: Decided here, where the value arrives, so the formatter spells what
        #: it is told instead of inspecting the text.
        self.null_needs_e_prefix = _needs_e_prefix(null)
        self.delimiter_needs_e_prefix = _needs_e_prefix(delimiter)
        self.quote_needs_e_prefix = _needs_e_prefix(quote)
        self.escape_needs_e_prefix = _needs_e_prefix(escape)

    @property
    def format_method(self) -> str:
        return "format_copy_to_statement"


class PostgresCopyFromStatement(BaseExpression):
    """A PostgreSQL ``COPY ... FROM STDIN`` expression."""

    def __init__(
        self,
        dialect: "SQLDialectBase",
        table_name: str,
        *,
        schema: Optional[str] = None,
        columns: Optional[Sequence[str]] = None,
        format: Union[PostgresCopyFormat, str] = PostgresCopyFormat.TEXT,
        header: Optional[CopyHeader] = None,
        null: Optional[str] = None,
        default: Optional[str] = None,
        delimiter: Optional[str] = None,
        quote: Optional[str] = None,
        escape: Optional[str] = None,
        force_not_null: Optional[CopyColumnSelection] = None,
        force_null: Optional[CopyColumnSelection] = None,
        freeze: bool = False,
        where: Optional[BaseExpression] = None,
        on_error: Optional[Union[PostgresCopyOnError, str]] = None,
        reject_limit: Optional[int] = None,
        encoding: Optional[str] = None,
        log_verbosity: Optional[Union[PostgresCopyLogVerbosity, str]] = None,
    ):
        super().__init__(dialect)
        if where is not None and not isinstance(where, BaseExpression):
            raise TypeError("COPY FROM WHERE must be a BaseExpression")
        self.table_name = table_name
        self.schema = schema
        self.columns = _copy_columns(columns, "columns")
        self.format = _enum_value(format)
        self.header = header
        self.null = null
        self.default = default
        self.delimiter = delimiter
        self.quote = quote
        self.escape = escape
        self.force_not_null = _copy_force_columns(force_not_null)
        self.force_null = _copy_force_columns(force_null)
        self.freeze = freeze
        self.where = where
        self.on_error = None if on_error is None else _enum_value(on_error)
        self.reject_limit = reject_limit
        self.encoding = encoding
        self.log_verbosity = None if log_verbosity is None else _enum_value(log_verbosity)
        #: Whether each literal option is written with an ``E''`` prefix.
        #: Decided here, where the value arrives, so the formatter spells what
        #: it is told instead of inspecting the text.
        self.null_needs_e_prefix = _needs_e_prefix(null)
        self.default_needs_e_prefix = _needs_e_prefix(default)
        self.delimiter_needs_e_prefix = _needs_e_prefix(delimiter)
        self.quote_needs_e_prefix = _needs_e_prefix(quote)
        self.escape_needs_e_prefix = _needs_e_prefix(escape)
        self.encoding_needs_e_prefix = _needs_e_prefix(encoding)

    @property
    def format_method(self) -> str:
        return "format_copy_from_statement"
