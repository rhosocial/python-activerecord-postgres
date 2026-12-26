# tests/rhosocial/activerecord_postgres_test/feature/ddl/core/test_rule_text_search_ddl.py
"""Formatting tests for PostgreSQL RULE and TEXT SEARCH DICTIONARY DDL statements."""

from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.rule import (
    PostgresCreateRuleStatement,
    PostgresDropRuleStatement,
)
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.text_search import (
    PostgresAlterTextSearchDictionaryStatement,
    PostgresCreateTextSearchDictionaryStatement,
    PostgresDropTextSearchDictionaryStatement,
)


def test_create_rule_nothing():
    d = PostgresDialect((16, 0, 0))
    sql, params = PostgresCreateRuleStatement(
        d, "no_insert", "mytab", "INSERT", nothing=True
    ).to_sql()
    assert sql == 'CREATE RULE "no_insert" AS ON INSERT TO "mytab" DO NOTHING'
    assert params == ()


def test_create_rule_instead_command_with_schema():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresCreateRuleStatement(
        d,
        "no_insert",
        "mytab",
        "INSERT",
        schema="public",
        instead=True,
        command="INSERT INTO audit_log DEFAULT VALUES",
    ).to_sql()
    assert sql == (
        'CREATE RULE "no_insert" AS ON INSERT TO "public"."mytab" '
        "DO INSTEAD INSERT INTO audit_log DEFAULT VALUES"
    )


def test_create_rule_also_multiple_commands():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresCreateRuleStatement(
        d,
        "upd_view",
        "myview",
        "UPDATE",
        also=True,
        commands=(
            "UPDATE base SET x = NEW.x WHERE id = OLD.id",
            "INSERT INTO log VALUES ('u')",
        ),
    ).to_sql()
    assert sql == (
        'CREATE RULE "upd_view" AS ON UPDATE TO "myview" DO ALSO '
        "(UPDATE base SET x = NEW.x WHERE id = OLD.id; INSERT INTO log VALUES ('u'))"
    )


def test_drop_rule():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresDropRuleStatement(
        d, "no_insert", "mytab", if_exists=True, cascade=True
    ).to_sql()
    assert sql == 'DROP RULE IF EXISTS "no_insert" ON "mytab" CASCADE'


def test_create_text_search_dictionary():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresCreateTextSearchDictionaryStatement(
        d, "mydict", "simple", options={"STOPWORDS": "english"}
    ).to_sql()
    assert sql == (
        'CREATE TEXT SEARCH DICTIONARY "mydict" ( TEMPLATE = "simple", STOPWORDS = \'english\' )'
    )


def test_create_text_search_dictionary_schema_qualified():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresCreateTextSearchDictionaryStatement(
        d, "mydict", "pg_catalog.simple", schema="public"
    ).to_sql()
    assert sql == (
        'CREATE TEXT SEARCH DICTIONARY "public"."mydict" ( TEMPLATE = "pg_catalog"."simple" )'
    )


def test_alter_text_search_dictionary_options():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresAlterTextSearchDictionaryStatement(
        d, "mydict", options={"STOPWORDS": "german"}
    ).to_sql()
    assert sql == "ALTER TEXT SEARCH DICTIONARY \"mydict\" (STOPWORDS = 'german')"


def test_alter_text_search_dictionary_rename():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresAlterTextSearchDictionaryStatement(
        d, "mydict", new_name="newdict"
    ).to_sql()
    assert sql == 'ALTER TEXT SEARCH DICTIONARY "mydict" RENAME TO "newdict"'


def test_drop_text_search_dictionary():
    d = PostgresDialect((16, 0, 0))
    sql, _ = PostgresDropTextSearchDictionaryStatement(
        d, "mydict", if_exists=True, restrict=True
    ).to_sql()
    assert sql == 'DROP TEXT SEARCH DICTIONARY IF EXISTS "mydict" RESTRICT'
