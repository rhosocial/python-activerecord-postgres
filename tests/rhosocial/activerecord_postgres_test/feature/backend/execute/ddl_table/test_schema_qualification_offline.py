# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/ddl_table/test_schema_qualification_offline.py
"""Offline schema-qualification tests (no database connection).

Resolution order for SQL object references:

1. the model's own ``schema_name()`` declaration;
2. the connection config's ``default_schema``;
3. neither -> object names stay unqualified.
"""

from typing import ClassVar, Optional
from unittest.mock import patch

import pytest

from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.backend.async_backend import (
    AsyncPostgresBackend,
)
from rhosocial.activerecord.backend.impl.postgres.config import PostgresConnectionConfig
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.base.derivation import _TableDeriver
from rhosocial.activerecord.base.field_proxy import FieldProxy
from rhosocial.activerecord.model import ActiveRecord


def make_config(**overrides) -> PostgresConnectionConfig:
    params = dict(
        host="localhost",
        port=5432,
        database="test",
        username="postgres",
        password="",
    )
    params.update(overrides)
    return PostgresConnectionConfig(**params)


def bind(model, config):
    """Bind a backend without connecting (no server needed)."""
    model.__connection_config__ = config
    model.__backend_class__ = PostgresBackend
    model.__backend__ = PostgresBackend(connection_config=config)


class DeclaredModel(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "items"

    @classmethod
    def schema_name(cls):
        return "model_schema"

    c: ClassVar[FieldProxy] = FieldProxy()

    id: Optional[int] = None
    name: str = ""


class UndeclaredModel(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "items"

    c: ClassVar[FieldProxy] = FieldProxy()

    id: Optional[int] = None
    name: str = ""


class TestPostgresBackendDefaultSchema:
    def test_unconfigured_default_schema_is_none(self):
        backend = PostgresBackend(connection_config=make_config())
        assert backend.get_default_schema() is None

    def test_configured_default_schema_is_returned(self):
        backend = PostgresBackend(connection_config=make_config(default_schema="tenant_a"))
        assert backend.get_default_schema() == "tenant_a"

    def test_backend_kwargs_forward_default_schema(self):
        backend = PostgresBackend(host="localhost", database="test", default_schema="tenant_a")
        assert backend.config.default_schema == "tenant_a"
        assert backend.get_default_schema() == "tenant_a"

    def test_default_schema_is_not_a_connection_string_parameter(self):
        config = make_config(default_schema="tenant_a")
        assert "default_schema" not in config.to_connection_string()

    def test_default_schema_is_in_to_dict(self):
        config = make_config(default_schema="tenant_a")
        assert config.to_dict()["default_schema"] == "tenant_a"

    def test_sync_connect_does_not_forward_default_schema(self):
        config = make_config(default_schema="tenant_a")
        backend = PostgresBackend(connection_config=config)
        with patch(
            "rhosocial.activerecord.backend.impl.postgres.backend.backend.psycopg.connect"
        ) as connect:
            backend.connect()
        params = connect.call_args.kwargs
        assert "default_schema" not in params
        assert "search_path" not in params

    def test_sync_connect_forwards_user_options(self):
        config = make_config(options={"search_path": "public,extensions"})
        backend = PostgresBackend(connection_config=config)
        with patch(
            "rhosocial.activerecord.backend.impl.postgres.backend.backend.psycopg.connect"
        ) as connect:
            backend.connect()
        params = connect.call_args.kwargs
        assert params["options"] == "-c search_path=public,extensions"

    @pytest.mark.asyncio
    async def test_async_connect_does_not_forward_default_schema(self):
        config = make_config(default_schema="tenant_a")
        backend = AsyncPostgresBackend(connection_config=config)
        connect = patch(
            "rhosocial.activerecord.backend.impl.postgres.backend.async_backend.AsyncConnection.connect"
        )
        with connect as mock_connect:
            mock_connect.return_value.set_autocommit = self._noop_coroutine
            await backend.connect()
        params = mock_connect.call_args.kwargs
        assert "default_schema" not in params
        assert "search_path" not in params

    @pytest.mark.asyncio
    async def test_async_connect_forwards_user_options(self):
        config = make_config(options={"search_path": "public,extensions"})
        backend = AsyncPostgresBackend(connection_config=config)
        connect = patch(
            "rhosocial.activerecord.backend.impl.postgres.backend.async_backend.AsyncConnection.connect"
        )
        with connect as mock_connect:
            mock_connect.return_value.set_autocommit = self._noop_coroutine
            await backend.connect()
        params = mock_connect.call_args.kwargs
        assert params["options"] == "-c search_path=public,extensions"

    @staticmethod
    async def _noop_coroutine(*args, **kwargs):
        return None


class TestModelSchemaResolution:
    def teardown_method(self):
        for model in (DeclaredModel, UndeclaredModel):
            model.__backend__ = None

    def test_declared_model_ignores_connection_default(self):
        bind(DeclaredModel, make_config(default_schema="tenant_a"))
        assert DeclaredModel.effective_schema_name() == "model_schema"

    def test_undeclared_model_uses_connection_default(self):
        bind(UndeclaredModel, make_config(default_schema="tenant_a"))
        assert UndeclaredModel.effective_schema_name() == "tenant_a"

    def test_undeclared_model_without_default_is_none(self):
        bind(UndeclaredModel, make_config())
        assert UndeclaredModel.effective_schema_name() is None


class TestQuerySchemaQualification:
    def teardown_method(self):
        for model in (DeclaredModel, UndeclaredModel):
            model.__backend__ = None

    def test_declared_model_query_uses_model_schema(self):
        bind(DeclaredModel, make_config(default_schema="tenant_a"))
        sql, _ = DeclaredModel.query().where(DeclaredModel.c.name == "x").to_sql()
        assert 'FROM "model_schema"."items"' in sql
        assert "tenant_a" not in sql

    def test_undeclared_model_query_uses_connection_default(self):
        bind(UndeclaredModel, make_config(default_schema="tenant_a"))
        sql, _ = UndeclaredModel.query().where(UndeclaredModel.c.name == "x").to_sql()
        assert 'FROM "tenant_a"."items"' in sql

    def test_undeclared_model_query_without_default_is_unqualified(self):
        bind(UndeclaredModel, make_config())
        sql, _ = UndeclaredModel.query().where(UndeclaredModel.c.name == "x").to_sql()
        assert 'FROM "items"' in sql
        assert '."items"' not in sql

    def test_join_uses_each_models_own_schema(self):
        bind(DeclaredModel, make_config(default_schema="tenant_a"))
        bind(UndeclaredModel, make_config(default_schema="tenant_a"))
        sql, _ = (
            UndeclaredModel.query()
            .join(DeclaredModel, on=UndeclaredModel.c.id == DeclaredModel.c.id)
            .select(UndeclaredModel.c.name)
            .to_sql()
        )
        assert 'FROM "tenant_a"."items"' in sql
        assert 'JOIN "model_schema"."items"' in sql


class TestDdlSchemaQualification:
    def teardown_method(self):
        for model in (DeclaredModel, UndeclaredModel):
            model.__backend__ = None

    def test_declared_model_ddl_uses_model_schema(self):
        bind(DeclaredModel, make_config(default_schema="tenant_a"))
        deriver = _TableDeriver(DeclaredModel, PostgresDialect())
        sql, _ = deriver.create_statement().to_sql()
        assert 'CREATE TABLE "model_schema"."items"' in sql

    def test_undeclared_model_ddl_uses_connection_default(self):
        bind(UndeclaredModel, make_config(default_schema="tenant_a"))
        deriver = _TableDeriver(UndeclaredModel, PostgresDialect())
        sql, _ = deriver.create_statement().to_sql()
        assert 'CREATE TABLE "tenant_a"."items"' in sql

    def test_undeclared_model_ddl_without_default_is_unqualified(self):
        bind(UndeclaredModel, make_config())
        deriver = _TableDeriver(UndeclaredModel, PostgresDialect())
        sql, _ = deriver.create_statement().to_sql()
        assert 'CREATE TABLE "items"' in sql
        assert '."items"' not in sql

    def test_drop_table_statement_uses_connection_default(self):
        bind(UndeclaredModel, make_config(default_schema="tenant_a"))
        deriver = _TableDeriver(UndeclaredModel, PostgresDialect())
        sql, _ = deriver.drop_statement().to_sql()
        assert 'DROP TABLE "tenant_a"."items"' in sql
