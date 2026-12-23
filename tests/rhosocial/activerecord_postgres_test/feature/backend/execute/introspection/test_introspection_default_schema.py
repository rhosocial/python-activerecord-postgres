# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/introspection/test_introspection_default_schema.py
"""Offline tests for ``default_schema`` config-aware resolution.

Both introspection stacks read the connection config's ``default_schema``:

1. ``PostgreSQLIntrospectorMixin.default_schema`` (introspector) reads
   ``self._backend.config``.
2. ``PostgresIntrospectionCapabilityMixin.default_schema`` (dialect SQL
   generation) reads ``self._config`` or ``self._backend``.

Resolution: config.default_schema when configured, otherwise 'public'.
"""
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.config import PostgresConnectionConfig
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.introspection import (
    PostgreSQLIntrospector,
)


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


def make_introspector(config: PostgresConnectionConfig) -> PostgreSQLIntrospector:
    backend = PostgresBackend(connection_config=config)
    return PostgreSQLIntrospector(backend, executor=object())


class TestIntrospectorDefaultSchema:
    """PostgreSQLIntrospectorMixin.default_schema (self._backend.config)."""

    def test_returns_public_when_not_configured(self):
        introspector = make_introspector(make_config())
        assert introspector.default_schema == "public"

    def test_returns_default_schema_from_config(self):
        introspector = make_introspector(make_config(default_schema="broker"))
        assert introspector.default_schema == "broker"


class TestDialectMixinDefaultSchema:
    """PostgresIntrospectionCapabilityMixin.default_schema (dialect)."""

    def test_returns_public_when_not_configured(self):
        assert PostgresDialect().default_schema == "public"

    def test_returns_default_schema_from_config(self):
        dialect = PostgresDialect()
        dialect._config = make_config(default_schema="broker")
        assert dialect.default_schema == "broker"

    def test_returns_schema_from_backend(self):
        dialect = PostgresDialect()
        backend = PostgresBackend(connection_config=make_config(default_schema="warehouse"))
        dialect._backend = backend
        assert dialect.default_schema == "warehouse"
