# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/cli/test_cli_rich_smoke.py
"""Style-only smoke tests for the rich rendering path.

``rich`` is optional, and it changes only how a command presents its answer.
What the answer *says* is asserted by the content suite, which marks itself
``no_rich``; this module is the other half of that split. It runs only where
rich is installed, drives one notable command per case (``status``,
``introspect``), and asserts that a table actually reached the console -- box
drawing, not contents. The backend is a stub and the introspectors return fixed
rows, so no server is involved. ``info`` is absent on purpose: it prints the
shared plain-text report and no longer has a rich path to smoke.
"""

import argparse

from support.rich_env import requires_rich

from rhosocial.activerecord.backend.impl.postgres.cli import introspect as introspect_mod
from rhosocial.activerecord.backend.impl.postgres.cli import status as status_mod

pytestmark = requires_rich

#: The characters a rich table or panel draws its frame with. Asserting that
#: several of them are present proves a frame reached the console; which frame,
#: and what it holds, is not this module's question.
BOX_CHARS = set("─━│┃┌┏┐┓└┗┘┛├┣┤┫┬┳┴┻┼╋╭╮╰╯┡┩╇╈")


def _boxed(text):
    return {character for character in text if character in BOX_CHARS}


class _StubIntrospector:
    """The introspector surface the two listing commands read."""

    def __init__(self):
        self.status = _StubStatusIntrospector()

    def list_tables(self, schema=None, include_system=False):
        return [{"name": "orders"}, {"name": "customers"}]


class _StubStatusIntrospector:
    def list_users(self):
        return [{"name": "postgres"}, {"name": "app_reader"}]


class _StubBackend:
    """The lifecycle the handlers use, with the connection object truthy."""

    def __init__(self, connection_config=None):
        self.connection_config = connection_config
        self._connection = object()
        self.introspector = _StubIntrospector()
        # A stub stands in for a backend without a dialect to ask.
        self.dialect = None

    def connect(self):
        pass

    def introspect_and_adapt(self):
        pass

    def disconnect(self):
        pass


def _make_args(parser_factory, argv):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    parser_factory(sub)
    return parser.parse_args(argv)


def test_status_renders_a_table(capsys, monkeypatch):
    monkeypatch.setattr(status_mod, "PostgresBackend", _StubBackend)
    status_mod.handle(_make_args(status_mod.create_parser, ["status", "users", "--database", "db"]))
    boxed = _boxed(capsys.readouterr().out)
    assert len(boxed) >= 4, f"no rich frame in the status output: {boxed}"


def test_introspect_renders_a_table(capsys, monkeypatch):
    monkeypatch.setattr(introspect_mod, "PostgresBackend", _StubBackend)
    introspect_mod.handle(
        _make_args(introspect_mod.create_parser, ["introspect", "tables", "--database", "db"])
    )
    boxed = _boxed(capsys.readouterr().out)
    assert len(boxed) >= 4, f"no rich frame in the introspect output: {boxed}"
