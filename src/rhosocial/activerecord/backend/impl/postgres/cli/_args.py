# src/rhosocial/activerecord/backend/impl/postgres/cli/_args.py
"""Typed reads of the optional flags CLI handlers accept.

``argparse`` namespaces carry whatever the parser declared, and the offline
tests drive the same handlers with hand-built namespaces that omit most
flags. Rather than probing each namespace for an attribute, the fields a
handler may read are declared once here with their defaults, and a namespace
is mapped onto them explicitly.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from typing import List, Optional


@dataclass(frozen=True)
class CliArgs:
    """The optional CLI flags a handler may read, with their defaults."""

    named_connection: Optional[str] = None
    connection_params: List[str] = field(default_factory=list)
    ssl: Optional[str] = None
    output: str = "table"
    rich_ascii: bool = False
    version: Optional[str] = None
    database: Optional[str] = None
    is_async: bool = False
    column: Optional[str] = None
    right_table: Optional[str] = None
    right_column: Optional[str] = None
    schema: Optional[str] = None
    catalog: Optional[str] = None
    partition_command: Optional[str] = None

    @classmethod
    def of(cls, args: argparse.Namespace) -> "CliArgs":
        """Map a parsed namespace onto the declared flags."""
        values = vars(args)
        return cls(
            named_connection=values.get("named_connection"),
            connection_params=values.get("connection_params", []),
            ssl=values.get("ssl"),
            output=values.get("output", "table"),
            rich_ascii=values.get("rich_ascii", False),
            version=values.get("version"),
            database=values.get("database"),
            is_async=values.get("is_async", False),
            column=values.get("column"),
            right_table=values.get("right_table"),
            right_column=values.get("right_column"),
            schema=values.get("schema"),
            catalog=values.get("catalog"),
            partition_command=values.get("partition_command"),
        )
