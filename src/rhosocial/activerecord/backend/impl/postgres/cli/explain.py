# src/rhosocial/activerecord/backend/impl/postgres/cli/explain.py
"""explain subcommand - PostgreSQL adapter for the shared backend CLI.

The shared ``rhosocial.activerecord.backend.cli.explain`` owns the command,
input modes, explainability checks and exit codes. This module supplies the
PostgreSQL connection flags and backend factories.
"""

from __future__ import annotations

import argparse
from typing import Any

from rhosocial.activerecord.backend.cli import explain as explain_cli
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.backend.async_backend import (
    AsyncPostgresBackend,
)

from .connection import add_connection_args, resolve_connection_config_from_args

__all__ = ["PostgresExplainCliAdapter", "create_parser", "handle"]


class PostgresExplainCliAdapter:
    """PostgreSQL's half of the shared explain command."""

    def add_connection_args(self, parser: argparse.ArgumentParser) -> None:
        """Add the PostgreSQL connection flags to *parser*."""
        add_connection_args(parser)

    def open_sync_backend(self, args: argparse.Namespace) -> Any:
        """Return an unconnected PostgreSQL backend for *args*."""
        return PostgresBackend(connection_config=resolve_connection_config_from_args(args))

    def open_async_backend(self, args: argparse.Namespace) -> Any:
        """Return an unconnected asynchronous PostgreSQL backend for *args*."""
        return AsyncPostgresBackend(connection_config=resolve_connection_config_from_args(args))

    def run_coroutine(self, coroutine: Any) -> Any:
        """Run the coroutine on the selector loop psycopg needs on Windows."""
        from rhosocial.activerecord.backend.impl.postgres.async_support import (
            run_coroutine,
        )

        return run_coroutine(coroutine)


_ADAPTER = PostgresExplainCliAdapter()


def create_parser(subparsers):
    """Register the shared ``explain`` command with the PostgreSQL adapter."""
    return explain_cli.register(subparsers, _ADAPTER)


def handle(args):
    """Run one ``explain`` command and translate its exit code to the shell."""
    explain_cli.run_or_exit(args, _ADAPTER)
