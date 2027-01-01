# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/dml_update_delete/test_update_all_json_adapter.py
"""``update_all`` routes values through the model's field adapters on PostgreSQL.

A JSON or JSONB list column must survive a bulk update exactly as it survives
``save()``: an empty Python list is serialised by the JSON adapter selected from
the field declaration instead of being sent as a PostgreSQL empty array, and
reading the row back yields a Python list. Both column types are covered because
the observed defect landed in a ``json`` column, where a list bound as an array
literal became ``{}`` and the model then refused its own row.
"""

from typing import ClassVar, List, Optional

import pytest
import pytest_asyncio
from typing_extensions import Annotated

from rhosocial.activerecord.backend.expression.types import JsonBType, JsonType
from rhosocial.activerecord.backend.impl.postgres.backend import (
    AsyncPostgresBackend,
    PostgresBackend,
)
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.base import FieldProxy, UseColumn, UseSqlType
from rhosocial.activerecord.model import ActiveRecord, AsyncActiveRecord

DDL = ExecutionOptions(stmt_type=StatementType.DDL)

_TABLE = "jsonb_list_records"
_CREATE_TABLE = (
    f"CREATE TABLE {_TABLE} ("
    "id SERIAL PRIMARY KEY, "
    "name TEXT NOT NULL, "
    "artifacts JSONB NOT NULL, "
    "documents JSON NOT NULL, "
    "items_json JSONB NOT NULL"
    ")"
)


class JsonBListRecord(ActiveRecord):
    __primary_key__ = "id"

    @classmethod
    def table_name(cls) -> str:
        return _TABLE

    c: ClassVar[FieldProxy] = FieldProxy()

    id: Optional[int] = None
    name: str = ""
    artifacts: Annotated[List[dict], UseSqlType(JsonBType())] = []
    documents: Annotated[List[dict], UseSqlType(JsonType())] = []
    items: Annotated[List[dict], UseColumn("items_json"), UseSqlType(JsonBType())] = []


class AsyncJsonBListRecord(AsyncActiveRecord):
    __primary_key__ = "id"

    @classmethod
    def table_name(cls) -> str:
        return _TABLE

    c: ClassVar[FieldProxy] = FieldProxy()

    id: Optional[int] = None
    name: str = ""
    artifacts: Annotated[List[dict], UseSqlType(JsonBType())] = []
    documents: Annotated[List[dict], UseSqlType(JsonType())] = []
    items: Annotated[List[dict], UseColumn("items_json"), UseSqlType(JsonBType())] = []


@pytest.fixture
def jsonb_list_model(postgres_backend_single):
    backend = postgres_backend_single
    backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
    backend.execute(_CREATE_TABLE, options=DDL)
    JsonBListRecord.configure(backend.config, PostgresBackend)
    try:
        yield JsonBListRecord
    finally:
        backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
        JsonBListRecord.backend().disconnect()


@pytest_asyncio.fixture
async def async_jsonb_list_model(async_postgres_backend_single):
    backend = async_postgres_backend_single
    await backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
    await backend.execute(_CREATE_TABLE, options=DDL)
    await AsyncJsonBListRecord.configure(backend.config, AsyncPostgresBackend)
    try:
        yield AsyncJsonBListRecord
    finally:
        await backend.execute(f"DROP TABLE IF EXISTS {_TABLE} CASCADE", options=DDL)
        await AsyncJsonBListRecord.backend().disconnect()


class TestUpdateAllAdaptsJsonListColumn:
    def test_empty_list_is_written_and_read_back_as_list(self, jsonb_list_model):
        record = jsonb_list_model(
            name="run-1",
            artifacts=[{"name": "sheet"}],
            documents=[{"name": "note"}],
            items=[{"name": "initial"}],
        )
        record.save()

        affected = (
            jsonb_list_model.query()
            .where(jsonb_list_model.c.name == "run-1")
            .update_all({"artifacts": [], "documents": []})
        )

        assert affected == 1
        loaded = jsonb_list_model.query().where(jsonb_list_model.c.name == "run-1").one()
        # JSONB and JSON columns alike: an empty list, not a PostgreSQL empty
        # array and not the ``{}`` an array literal turns into when the column
        # is read back as a JSON document.
        assert loaded.artifacts == []
        assert loaded.documents == []
        assert loaded.items == [{"name": "initial"}]

    def test_non_empty_list_replaces_the_previous_value(self, jsonb_list_model):
        record = jsonb_list_model(name="run-2", artifacts=[], documents=[], items=[])
        record.save()

        jsonb_list_model.query().where(jsonb_list_model.c.name == "run-2").update_all(
            {
                "artifacts": [{"name": "sheet"}, {"name": "chart"}],
                "documents": [{"name": "json-column"}],
                "items": [{"name": "custom-column"}],
            }
        )

        loaded = jsonb_list_model.query().where(jsonb_list_model.c.name == "run-2").one()
        assert loaded.artifacts == [{"name": "sheet"}, {"name": "chart"}]
        assert loaded.documents == [{"name": "json-column"}]
        assert loaded.items == [{"name": "custom-column"}]


class TestAsyncUpdateAllAdaptsJsonListColumn:
    async def test_empty_list_is_written_and_read_back_as_list(self, async_jsonb_list_model):
        record = async_jsonb_list_model(
            name="run-async",
            artifacts=[{"name": "sheet"}],
            documents=[{"name": "note"}],
            items=[{"name": "initial"}],
        )
        await record.save()

        affected = (
            await async_jsonb_list_model.query()
            .where(async_jsonb_list_model.c.name == "run-async")
            .update_all({"artifacts": [], "documents": []})
        )

        assert affected == 1
        loaded = (
            await async_jsonb_list_model.query()
            .where(async_jsonb_list_model.c.name == "run-async")
            .one()
        )
        assert loaded.artifacts == []
        assert loaded.documents == []
        assert loaded.items == [{"name": "initial"}]

    async def test_non_empty_list_replaces_the_previous_value(self, async_jsonb_list_model):
        record = async_jsonb_list_model(name="run-async-2", artifacts=[], documents=[], items=[])
        await record.save()

        await async_jsonb_list_model.query().where(
            async_jsonb_list_model.c.name == "run-async-2"
        ).update_all(
            {
                "artifacts": [{"name": "sheet"}],
                "documents": [{"name": "json-column"}],
                "items": [{"name": "custom-column"}],
            }
        )

        loaded = (
            await async_jsonb_list_model.query()
            .where(async_jsonb_list_model.c.name == "run-async-2")
            .one()
        )
        assert loaded.artifacts == [{"name": "sheet"}]
        assert loaded.documents == [{"name": "json-column"}]
        assert loaded.items == [{"name": "custom-column"}]
