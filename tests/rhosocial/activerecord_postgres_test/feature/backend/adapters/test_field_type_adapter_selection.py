# tests/rhosocial/activerecord_postgres_test/feature/backend/adapters/test_field_type_adapter_selection.py
"""DB-free selection guard: JSON-family ``UseSqlType`` routes list fields to JSON.

PostgreSQL maps ``list`` to its native array adapter (``PostgresListAdapter``)
and ``dict`` to JSON. A ``list`` field declared with ``UseSqlType(JsonType())``
or ``UseSqlType(JsonBType())`` is a JSON document, not a PostgreSQL array, so
the JSON adapter must win over the array suggestion. No connection is opened.
"""

from typing import List, Optional

import pytest
from typing_extensions import Annotated

from rhosocial.activerecord.base import UseAdapter, UseSqlType
from rhosocial.activerecord.backend.expression.types import JsonBType, JsonType, TextType
from rhosocial.activerecord.backend.impl.postgres.adapters.base import PostgresListAdapter
from rhosocial.activerecord.backend.impl.postgres.backend import (
    AsyncPostgresBackend,
    PostgresBackend,
)
from rhosocial.activerecord.backend.type_adapter import BaseSQLTypeAdapter, JSONAdapter
from rhosocial.activerecord.model import ActiveRecord


class UpperAdapter(BaseSQLTypeAdapter):
    """A custom adapter that is not part of any backend inventory."""

    def _do_to_database(self, value, target_type, options=None):
        return value.upper()

    def _do_from_database(self, value, target_type, options=None):
        return value.lower()


class JsonDeclaredListModel(ActiveRecord):
    @classmethod
    def table_name(cls) -> str:
        return "json_declared_list_models"

    id: Optional[int] = None
    plain_arrays: List[str] = []
    text_declared: Annotated[List[str], UseSqlType(TextType())] = []
    json_lists: Annotated[List[str], UseSqlType(JsonType())] = []
    jsonb_lists: Annotated[List[dict], UseSqlType(JsonBType())] = []
    optional_jsonb_lists: Annotated[Optional[List[dict]], UseSqlType(JsonBType())] = None
    payload: Annotated[dict, UseSqlType(JsonBType())] = {}


class ExplicitAdapterModel(ActiveRecord):
    @classmethod
    def table_name(cls) -> str:
        return "json_sql_type_explicit_adapter_models"

    id: Optional[int] = None
    values: Annotated[
        List[str],
        UseSqlType(JsonType()),
        UseAdapter(UpperAdapter(), int),
    ] = []


@pytest.fixture(params=[PostgresBackend, AsyncPostgresBackend])
def backend(request):
    """A constructed backend: neither branch opens a connection."""
    return request.param(database="adapter_selection_unit")


def _bind(model, backend):
    model.__backend__ = backend


def test_json_declared_list_selects_json_adapter(backend):
    _bind(JsonDeclaredListModel, backend)

    adapters = JsonDeclaredListModel.get_field_type_adapters()

    # No JSON declaration: PostgreSQL's list suggestion (the array adapter) wins.
    assert isinstance(adapters["plain_arrays"][0], PostgresListAdapter)
    assert adapters["plain_arrays"][1] is list
    assert isinstance(adapters["text_declared"][0], PostgresListAdapter)
    # JsonType / JsonBType declarations route list fields to the JSON adapter.
    for field_name in ("json_lists", "jsonb_lists", "optional_jsonb_lists"):
        adapter, target = adapters[field_name]
        assert isinstance(adapter, JSONAdapter), field_name
        assert not isinstance(adapter, PostgresListAdapter), field_name
        assert target is str, field_name
    assert isinstance(adapters["payload"][0], JSONAdapter)
    assert adapters["payload"][1] is str


def test_explicit_adapter_declaration_wins_over_json_sql_type(backend):
    _bind(ExplicitAdapterModel, backend)

    adapter, target = ExplicitAdapterModel.get_field_type_adapters()["values"]

    assert isinstance(adapter, UpperAdapter)
    assert target is int
