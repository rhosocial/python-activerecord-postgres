# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_table_lifecycle_plan.py
"""PostgreSQL's CREATE/DROP TABLE plan: roles, order and partition children.

Offline only: the suggestion reads the dialect's version and the frozen
request; no server is needed.
"""

from datetime import date

import pytest

from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    IndexDefinition,
    TableConstraint,
    TableForeignKeyConstraint,
)
from rhosocial.activerecord.backend.expression.types import IntegerType
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.partition import (
    PostgresPartitionPlan,
    RangePolicy,
)
from rhosocial.activerecord.backend.suggestion import (
    CommentShape,
    ConstraintKind,
    ConstraintShape,
    CreateTableRequest,
    DropTableRequest,
    FailurePolicy,
    GeneratedKeyPreference,
    GeneratedKeyRequest,
    IndexShape,
    PartitionRequest,
    PartitionStrategy,
    SequenceDisposition,
    TableStepRole,
)


@pytest.fixture
def dialect():
    return PostgresDialect(version=(15, 0, 0))


def _table(dialect):
    return Table(dialect, "orders")


class TestCreatePlan:
    def test_split_layout_orders_indexes_and_comments_after_the_table(self, dialect):
        declaration = IndexDefinition(dialect, name="ix_orders_no", columns=["number"], unique=True)
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                indexes=(
                    IndexShape(
                        name="ix_orders_no",
                        columns=("number",),
                        unique=True,
                        declaration=declaration,
                    ),
                ),
                comments=CommentShape(
                    table=True,
                    columns=("number",),
                    table_text="orders table",
                    column_texts=("number comment",),
                ),
            )
        )
        assert answer.step_roles == (
            TableStepRole.TABLE,
            TableStepRole.INDEX,
            TableStepRole.COMMENT,
            TableStepRole.COMMENT,
        )
        assert answer.inline is False
        assert answer.layout.strategy == "split"
        assert answer.steps[1].statement.to_sql() == (
            'CREATE UNIQUE INDEX "ix_orders_no" ON "orders" ("number")',
            (),
        )

    def test_foreign_key_is_the_last_step(self, dialect):
        declaration = TableConstraint(
            dialect,
            branch=TableForeignKeyConstraint(
                dialect,
                columns=["user_id"],
                references=(Table(dialect, "users"), ["id"]),
            ),
            name="fk_orders_user",
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                constraints=(
                    ConstraintShape(
                        kind=ConstraintKind.FOREIGN_KEY,
                        name="fk_orders_user",
                        declaration=declaration,
                    ),
                ),
            )
        )
        assert answer.step_roles == (TableStepRole.TABLE, TableStepRole.CONSTRAINT)
        sql, params = answer.steps[-1].statement.to_sql()
        assert "ADD CONSTRAINT" in sql
        assert "FOREIGN KEY" in sql
        assert params == ()
        assert answer.inline is False

    def test_serial_key_stays_inline(self, dialect):
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                generated_key=GeneratedKeyRequest(default_type=IntegerType()),
            )
        )
        assert answer.step_roles == (TableStepRole.TABLE,)
        assert answer.generated_key.mechanism.value == "serial"
        assert answer.inline is True

    def test_sequence_key_comes_first(self, dialect):
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                generated_key=GeneratedKeyRequest(
                    default_type=IntegerType(),
                    preference=GeneratedKeyPreference.SEQUENCE,
                ),
            )
        )
        assert answer.step_roles == (
            TableStepRole.GENERATED_KEY_OBJECT,
            TableStepRole.TABLE,
        )
        assert answer.steps[0].statement is None  # the caller names the sequence
        assert answer.inline is False

    def test_partition_plan_becomes_child_table_steps(self, dialect):
        plan = PostgresPartitionPlan(
            parent="orders",
            method="RANGE",
            columns=("created_at",),
            policy=RangePolicy(bounds=((date(2024, 1, 1), date(2024, 2, 1)),)),
        )
        request = PartitionRequest.for_build(
            PartitionStrategy.RANGE,
            keys=(Column(dialect, "created_at"),),
            definitions=(plan,),
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(table=_table(dialect), partition=request)
        )
        assert answer.step_roles == (
            TableStepRole.TABLE,
            TableStepRole.PARTITION_CHILD,
        )
        child = answer.steps[1]
        assert child.target == "orders_2024_01_01"
        assert child.statement.to_sql()[0].startswith(
            'CREATE TABLE "orders_2024_01_01" PARTITION OF "orders"'
        )
        assert answer.inline is False
        assert answer.partition is not None
        assert answer.partition.operations

    def test_the_declared_order_is_total(self, dialect):
        index = IndexDefinition(dialect, name="ix_orders_no", columns=["number"])
        foreign_key = TableConstraint(
            dialect,
            branch=TableForeignKeyConstraint(
                dialect,
                columns=["user_id"],
                references=(Table(dialect, "users"), ["id"]),
            ),
            name="fk_orders_user",
        )
        plan = PostgresPartitionPlan(
            parent="orders",
            method="RANGE",
            columns=("created_at",),
            policy=RangePolicy(bounds=((date(2024, 1, 1), date(2024, 2, 1)),)),
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(
                table=_table(dialect),
                generated_key=GeneratedKeyRequest(
                    default_type=IntegerType(),
                    preference=GeneratedKeyPreference.SEQUENCE,
                ),
                partition=PartitionRequest.for_build(
                    PartitionStrategy.RANGE,
                    keys=(Column(dialect, "created_at"),),
                    definitions=(plan,),
                ),
                indexes=(
                    IndexShape(
                        name="ix_orders_no",
                        columns=("number",),
                        declaration=index,
                    ),
                ),
                comments=CommentShape(table=True, table_text="orders table"),
                constraints=(
                    ConstraintShape(
                        kind=ConstraintKind.FOREIGN_KEY,
                        name="fk_orders_user",
                        declaration=foreign_key,
                    ),
                ),
            )
        )
        assert answer.step_roles == (
            TableStepRole.GENERATED_KEY_OBJECT,
            TableStepRole.TABLE,
            TableStepRole.PARTITION_CHILD,
            TableStepRole.INDEX,
            TableStepRole.COMMENT,
            TableStepRole.CONSTRAINT,
        )

    def test_plain_request_keeps_the_historical_answer(self, dialect):
        answer = dialect.suggest_create_table(CreateTableRequest(table=_table(dialect)))
        assert answer.state.value == "absorbed"
        assert answer.inline is True
        assert answer.statements == ()
        assert answer.steps == ()


class TestDropPlan:
    def test_dependents_precede_the_table(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(
                table=_table(dialect),
                inbound_foreign_keys=("order_items.order_id",),
            )
        )
        assert answer.step_roles == (
            TableStepRole.DEPENDENT_CONSTRAINT,
            TableStepRole.TABLE,
        )
        assert answer.steps[0].target == "order_items.order_id"
        assert answer.steps[0].statement.to_sql() == (
            'ALTER TABLE "order_items" DROP CONSTRAINT "order_id"',
            (),
        )
        assert answer.inline is False

    def test_owned_sequence_is_dropped_with_the_table(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(table=_table(dialect), owned_sequences=("orders_id_seq",))
        )
        assert answer.sequence_dispositions == (
            ("orders_id_seq", SequenceDisposition.DROPPED_WITH_TABLE),
        )
        assert answer.steps == ()

    def test_external_sequence_is_dropped_after_the_table(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(table=_table(dialect), external_sequences=("orders_audit_seq",))
        )
        assert answer.step_roles == (TableStepRole.TABLE, TableStepRole.SEQUENCE)
        assert answer.steps[-1].target == "orders_audit_seq"
        assert answer.steps[-1].statement.to_sql() == (
            'DROP SEQUENCE "orders_audit_seq"',
            (),
        )
        assert answer.sequence_dispositions == (
            ("orders_audit_seq", SequenceDisposition.EXTERNAL_OWNER),
        )

    def test_modifiers_reach_the_table_statement(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(table=_table(dialect), if_exists=True, cascade=True)
        )
        assert answer.statements[0].to_sql() == (
            'DROP TABLE IF EXISTS "orders" CASCADE',
            (),
        )
        assert answer.inline is True

    def test_plain_request_keeps_the_historical_answer(self, dialect):
        answer = dialect.suggest_drop_table(DropTableRequest(table=_table(dialect)))
        assert answer.state.value == "valued"
        assert answer.inline is True
        assert answer.steps == ()
        assert len(answer.statements) == 1


class TestAdvisory:
    def test_transactional_chain_promises_atomicity(self, dialect):
        answer = dialect.suggest_drop_table(
            DropTableRequest(
                table=_table(dialect),
                inbound_foreign_keys=("order_items.order_id",),
                external_sequences=("orders_audit_seq",),
            )
        )
        assert answer.transactional_ddl is True
        assert answer.failure_policy is FailurePolicy.ATOMIC
        assert answer.advisories == ()
        assert len(answer.steps) == 3

    def test_engine_probe_says_owned_sequences_go_with_the_table(self, dialect):
        assert dialect.drops_owned_sequence_with_table() is True


class TestPartitionDecoration:
    def test_partition_answer_is_attached_even_without_children(self, dialect):
        request = PartitionRequest.for_build(
            PartitionStrategy.RANGE,
            keys=(Column(dialect, "created_at"),),
        )
        answer = dialect.suggest_create_table(
            CreateTableRequest(table=_table(dialect), partition=request)
        )
        assert answer.step_roles == (TableStepRole.TABLE,)
        assert answer.inline is True
        assert answer.partition is not None
        assert "PARTITION BY RANGE" in answer.partition.operations[0].to_sql()[0]
