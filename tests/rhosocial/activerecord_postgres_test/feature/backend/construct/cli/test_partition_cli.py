# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/cli/test_partition_cli.py
"""Offline contract for PostgreSQL's ``partition`` backend CLI.

Everything here is pure: the adapter's backend is a stand-in carrying a real
``PostgresDialect`` and a neutral partition state, so the capability matrix and
the suggestion answers are the backend's own while no server is contacted.
"""

import argparse
import io
import json
from datetime import date

import pytest

from rhosocial.activerecord.backend.cli import partition as partition_cli
from rhosocial.activerecord.backend.impl.postgres.cli import partition as partition_mod
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.introspection.types import (
    PartitionBound,
    PartitionScheme,
    PartitionState,
)
from rhosocial.activerecord.backend.suggestion import PartitionStrategy

DIALECT = PostgresDialect(version=(16, 0, 0))


class _FakeIntrospector:
    """The two catalogue calls the shared runner makes, without a server."""

    def __init__(self, state):
        self.state = state
        self.cleared = 0

    def clear_cache(self):
        self.cleared += 1

    def get_partition_state(self, table_name, schema=None):
        return self.state


class _FakeBackend:
    """What the shared runner reads from a backend, without a connection."""

    def __init__(self, dialect, state=None):
        self.dialect = dialect
        self.introspector = _FakeIntrospector(
            state
            if state is not None
            else PartitionState(
                scheme=PartitionScheme.RANGE,
                bounds=(PartitionBound(name="events_p1"),),
            )
        )
        self.executed = []
        self.disconnected = 0

    def introspect_and_adapt(self):
        return None

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def fetch_all(self, sql, params=()):
        return [
            {
                "name": "events",
                "level": 0,
                "parent": None,
                "schema_name": "public",
                "partition_key": "RANGE (created_at)",
                "bound": None,
                "row_count": None,
                "total_bytes": None,
                "is_partitioned": True,
            }
        ]

    def disconnect(self):
        self.disconnected += 1


@pytest.fixture
def backend(monkeypatch):
    fake = _FakeBackend(DIALECT)
    monkeypatch.setattr(partition_mod, "create_backend", lambda args: fake)
    return fake


@pytest.fixture
def parser():
    root = argparse.ArgumentParser(prog="pg")
    subparsers = root.add_subparsers(dest="command", required=True)
    partition_mod.create_parser(subparsers)
    return root


def _run(parser, argv):
    args = parser.parse_args(argv)
    out = io.StringIO()
    code = partition_cli.run(args, partition_mod._ADAPTER, out=out)
    return code, out.getvalue()


# ---------------------------------------------------------------------------
# Shared group
# ---------------------------------------------------------------------------


def test_parser_registers_the_partition_group(parser):
    args = parser.parse_args(["partition", "status"])
    assert args.command == "partition"
    assert args.partition_command == "status"
    assert args.format == "table"


def test_status_lists_every_operation(parser, backend):
    code, output = _run(parser, ["partition", "status"])
    assert code == partition_cli.EXIT_ACTION
    assert "dialect: Postgres" in output
    for operation in partition_cli.PartitionOperation:
        assert operation.value in output
    detach = next(line for line in output.splitlines() if line.startswith("detach"))
    assert "implemented" in detach
    sub_split = next(line for line in output.splitlines() if line.startswith("sub_split"))
    assert "absent" in sub_split


def test_a_valued_plan_renders_postgres_ddl(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "detach",
            "--strategy", "RANGE", "--name", "events_p1",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    assert 'ALTER TABLE "events" DETACH PARTITION "events_p1"' in output


def test_a_structurally_absent_plan_is_not_a_refusal(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "sub_split",
            "--strategy", "RANGE",
        ],
    )
    assert code == partition_cli.EXIT_ABSENT
    assert "structurally absent" in output


def test_json_plan_keeps_the_common_envelope(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "detach",
            "--strategy", "RANGE", "--name", "events_p1", "--format", "json",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    payload = json.loads(output)
    assert payload["operation"] == "detach"
    assert payload["table"] == "events"
    assert payload["implemented"] is True
    assert payload["state"] == "valued"
    assert payload["sql"][0]["sql"] == 'ALTER TABLE "events" DETACH PARTITION "events_p1"'


def test_apply_without_yes_executes_nothing(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "apply", "--table", "events", "--op", "table_drop",
            "--strategy", "RANGE",
        ],
    )
    # The whole-table drop is valued, but without --yes nothing is executed.
    assert code == partition_cli.EXIT_USAGE
    assert "pass --yes" in output
    assert backend.executed == []
    assert backend.disconnected == 1


# ---------------------------------------------------------------------------
# Every operation through plan
# ---------------------------------------------------------------------------

_PARTITION_ARG = "events_p3=RANGE:2026-01-01..2026-02-01"
_REPLACEMENT_ARG = "events_p1a=RANGE:2026-01-01..2026-01-16"

#: operation -> argv, exit code and the structured answer the CLI must report.
#: The table audits the whole shared vocabulary against this adapter: valued
#: where PostgreSQL renders SQL, refused where it declines with alternatives,
#: and structurally absent where no protocol exists. Retention is covered
#: separately because its cutoff is typed at the suggestion layer while the
#: CLI carries text.
_PLAN_CASES = {
    "build": {
        "argv": ["--key", "created_at"],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": (' PARTITION BY RANGE ("created_at")',),
    },
    "add": {
        "argv": ["--definition", _PARTITION_ARG],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": (
            'CREATE TABLE "events_p3" PARTITION OF "events" '
            "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        ),
    },
    "drop": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": (
            'ALTER TABLE "events" DETACH PARTITION "events_p1" CONCURRENTLY',
            'DROP TABLE IF EXISTS "events_p1"',
        ),
    },
    "truncate": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": ('TRUNCATE TABLE "events_p1"',),
    },
    "detach": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": ('ALTER TABLE "events" DETACH PARTITION "events_p1"',),
    },
    "attach": {
        "argv": ["--name", "events_p1", "--definition", _PARTITION_ARG],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": (
            'ALTER TABLE "events" ATTACH PARTITION "events_p1" '
            "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        ),
    },
    "exchange": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("detach", "attach"),
    },
    "split": {
        "argv": ["--source", "events_p1", "--target", _REPLACEMENT_ARG],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("detach", "attach"),
    },
    "merge": {
        "argv": ["--source", "events_p1", "--target", _PARTITION_ARG],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("detach", "attach"),
    },
    "coalesce": {
        "argv": ["--count", "2"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "remove_partitioning": {
        "argv": [],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "move": {
        "argv": ["--name", "events_p1", "--destination", "fast_ssd"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "analyze": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "check": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "optimize": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "rebuild": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("add", "drop"),
    },
    "repair": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_REFUSED,
        "status": "refused",
        "state": "absent",
        "alternatives": ("rebuild",),
    },
    "table_drop": {
        "argv": [],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": ('DROP TABLE "events"',),
    },
    "sub_add": {
        "argv": ["--definition", _PARTITION_ARG],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": (
            'CREATE TABLE "events_p3" PARTITION OF "events" '
            "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        ),
    },
    "sub_drop": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_ACTION,
        "status": "satisfied",
        "state": "valued",
        "sql": (
            'ALTER TABLE "events" DETACH PARTITION "events_p1" CONCURRENTLY',
            'DROP TABLE IF EXISTS "events_p1"',
        ),
    },
    "sub_split": {
        "argv": ["--source", "events_p1", "--target", _REPLACEMENT_ARG],
        "code": partition_cli.EXIT_ABSENT,
        "implemented": False,
    },
    "sub_merge": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_ABSENT,
        "implemented": False,
    },
    "sub_move": {
        "argv": ["--name", "events_p1", "--destination", "fast_ssd"],
        "code": partition_cli.EXIT_ABSENT,
        "implemented": False,
    },
    "sub_exchange": {
        "argv": ["--name", "events_p1"],
        "code": partition_cli.EXIT_ABSENT,
        "implemented": False,
    },
    "sub_coalesce": {
        "argv": ["--count", "2"],
        "code": partition_cli.EXIT_ABSENT,
        "implemented": False,
    },
}


def test_the_plan_cases_cover_the_shared_vocabulary():
    """Every operation except the separately-typed retention has one case."""
    expected = {item.value for item in partition_cli.PartitionOperation} - {"retention"}
    assert set(_PLAN_CASES) == expected


@pytest.mark.parametrize("operation", list(_PLAN_CASES), ids=list(_PLAN_CASES))
def test_every_operation_plans_through_the_cli(parser, backend, operation):
    case = _PLAN_CASES[operation]
    code, output = _run(
        parser,
        ["partition", "plan", "--table", "events", "--op", operation, *case["argv"]],
    )
    assert code == case["code"]
    lines = output.splitlines()
    if case.get("implemented") is False:
        assert lines[0] == f"{operation}: structurally absent"
        assert "does not implement the operation's protocol" in output
        return
    assert lines[0] == f"{operation}: {case['status']} / {case['state']}"
    for statement in case.get("sql", ()):
        assert f"  SQL: {statement}" in lines
    if case.get("alternatives"):
        assert f"  alternatives: {', '.join(case['alternatives'])}" in lines


@pytest.mark.parametrize("operation", list(_PLAN_CASES), ids=list(_PLAN_CASES))
def test_every_operation_plans_as_json(parser, backend, operation):
    case = _PLAN_CASES[operation]
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", operation,
            *case["argv"], "--format", "json",
        ],
    )
    assert code == case["code"]
    payload = json.loads(output)
    assert payload["operation"] == operation
    assert payload["table"] == "events"
    if case.get("implemented") is False:
        assert payload == {"operation": operation, "table": "events", "implemented": False}
        return
    assert payload["implemented"] is True
    assert payload["status"] == case["status"]
    assert payload["state"] == case["state"]
    assert [item["sql"] for item in payload["sql"]] == list(case.get("sql", ()))
    assert tuple(payload["alternatives"]) == case.get("alternatives", ())


# ---------------------------------------------------------------------------
# Retention: the cutoff is typed at the suggestion layer, text at the CLI
# ---------------------------------------------------------------------------


def test_retention_refuses_outside_a_range_scheme(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "retention",
            "--strategy", "LIST", "--cutoff", "2024-02-15",
        ],
    )
    assert code == partition_cli.EXIT_REFUSED
    assert output.splitlines()[0] == "retention: refused / absent"
    assert "  alternatives: retention" in output


def test_retention_refusal_as_json(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "retention",
            "--strategy", "LIST", "--cutoff", "2024-02-15", "--format", "json",
        ],
    )
    assert code == partition_cli.EXIT_REFUSED
    payload = json.loads(output)
    assert payload["operation"] == "retention"
    assert payload["status"] == "refused"
    assert payload["state"] == "absent"
    assert payload["sql"] == []
    assert payload["alternatives"] == ["retention"]


def test_retention_without_definitions_is_absent(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "retention",
            "--cutoff", "2024-02-15",
        ],
    )
    assert code == partition_cli.EXIT_NO_ACTION
    assert output.splitlines()[0] == "retention: satisfied / absent"


# ---------------------------------------------------------------------------
# Apply --yes
# ---------------------------------------------------------------------------


def test_apply_yes_executes_a_valued_chain(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "apply", "--table", "events", "--op", "drop",
            "--name", "events_p1", "--yes",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    assert backend.executed == [
        ('ALTER TABLE "events" DETACH PARTITION "events_p1" CONCURRENTLY', ()),
        ('DROP TABLE IF EXISTS "events_p1"', ()),
    ]
    assert "applied: partitions before=['events_p1'] after=['events_p1']" in output


def test_apply_yes_reports_the_executed_chain_as_json(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "apply", "--table", "events", "--op", "drop",
            "--name", "events_p1", "--yes", "--format", "json",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    payload = json.loads(output)
    assert payload["applied"] is True
    assert payload["partitions_before"] == ["events_p1"]
    assert payload["partitions_after"] == ["events_p1"]
    assert [item["sql"] for item in payload["sql"]] == [
        'ALTER TABLE "events" DETACH PARTITION "events_p1" CONCURRENTLY',
        'DROP TABLE IF EXISTS "events_p1"',
    ]
    assert len(backend.executed) == 2


@pytest.mark.parametrize(
    "operation,argv,expected",
    [
        ("exchange", ["--name", "events_p1"], partition_cli.EXIT_REFUSED),
        ("sub_split", [], partition_cli.EXIT_ABSENT),
    ],
)
def test_apply_yes_on_a_non_valued_operation_executes_nothing(
    parser, backend, operation, argv, expected
):
    code, _ = _run(
        parser,
        ["partition", "apply", "--table", "events", "--op", operation, "--yes", *argv],
    )
    assert code == expected
    assert backend.executed == []
    assert backend.disconnected == 1


# ---------------------------------------------------------------------------
# Adapter factories
# ---------------------------------------------------------------------------


def test_definition_parses_into_a_partition_spec():
    spec = partition_mod._ADAPTER.make_definition(
        DIALECT, "events_p3=RANGE:2026-01-01..2026-02-01"
    )
    assert spec.name == "events_p3"
    assert spec.method == "RANGE"
    assert spec.bounds == {"from": date(2026, 1, 1), "to": date(2026, 2, 1)}
    assert spec.range_start == date(2026, 1, 1)
    assert spec.range_end == date(2026, 2, 1)
    assert spec.is_leaf is True


def test_list_and_hash_definitions():
    adapter = partition_mod._ADAPTER
    listed = adapter.make_definition(DIALECT, "events_active=LIST:active,pending")
    assert listed.bounds == {"values": ("active", "pending")}
    hashed = adapter.make_definition(DIALECT, "events_h0=HASH:4:0")
    assert hashed.bounds == {"modulus": 4, "remainder": 0}


def test_default_definition():
    spec = partition_mod._ADAPTER.make_definition(DIALECT, "events_default=DEFAULT")
    assert spec.bounds == {"default": True}


def test_definition_rejects_malformed_text():
    with pytest.raises(ValueError, match="NAME=VALUE"):
        partition_mod._ADAPTER.make_definition(DIALECT, "events_p1")


def test_subpartition_parses_strategy_keys_and_count():
    sub = partition_mod._ADAPTER.make_subpartition(DIALECT, "RANGE:created_at:4")
    assert sub.strategy is PartitionStrategy.RANGE
    assert sub.keys == ("created_at",)
    assert sub.count == 4
    assert partition_mod._ADAPTER.make_subpartition(DIALECT, "LIST:status").count is None


def test_add_plan_consumes_the_definition(parser, backend):
    code, output = _run(
        parser,
        [
            "partition", "plan", "--table", "events", "--op", "add",
            "--strategy", "RANGE",
            "--definition", "events_p3=RANGE:2026-01-01..2026-02-01",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    assert 'CREATE TABLE "events_p3" PARTITION OF "events"' in output
    assert "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')" in output


# ---------------------------------------------------------------------------
# PostgreSQL-only verbs
# ---------------------------------------------------------------------------


def test_extra_verbs_are_registered(parser):
    default = parser.parse_args(["partition", "add-default", "--table", "events"])
    assert default.partition_command == "add-default"
    assert default.name is None
    tree = parser.parse_args(["partition", "tree", "--table", "events", "--format", "json"])
    assert tree.partition_command == "tree"
    assert tree.stats is True


def test_add_default_prints_ddl_without_yes(parser, backend, capsys):
    args = parser.parse_args(
        ["partition", "add-default", "--table", "events", "--name", "events_default"]
    )
    with pytest.raises(SystemExit) as exc:
        partition_mod.handle(args)
    assert exc.value.code == partition_cli.EXIT_USAGE
    captured = capsys.readouterr()
    assert 'CREATE TABLE "events_default" PARTITION OF "events" DEFAULT' in captured.out
    assert backend.executed == []


def test_add_default_executes_with_yes(parser, backend):
    args = parser.parse_args(["partition", "add-default", "--table", "events", "--yes"])
    partition_mod.handle(args)
    assert backend.executed == [
        ('CREATE TABLE "events_default" PARTITION OF "events" DEFAULT', ())
    ]


def test_tree_renders_json(parser, backend, capsys):
    args = parser.parse_args(["partition", "tree", "--table", "events", "--format", "json"])
    partition_mod.handle(args)
    payload = json.loads(capsys.readouterr().out)
    assert payload[0]["name"] == "events"
    assert payload[0]["level"] == 0
