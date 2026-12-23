# src/rhosocial/activerecord/backend/impl/postgres/suggestion/create_table_suggestion.py
"""PostgreSQL's CREATE TABLE declaration suggestion."""

from __future__ import annotations

from typing import Any, List, Optional, Tuple

from ....expression.objects import Table
from ....suggestion import (
    ConstraintKind,
    CreateTableLayoutRequest,
    CreateTableSuggestion,
    PartitionBuildRequest,
    PartitionProperty,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableStep,
    TableStepRole,
    chain_advisories,
    comment_statements,
    constraint_step_statements,
    create_index_statements,
    create_table_steps,
    failure_policy,
    generated_key_object,
    has_plan_facts,
    partition_property_reports,
    supplied_properties,
    CreateTableRequest,
)
from ....suggestion.protocols import GeneratedKeySuggestionSupport, PartitionBuildSuggestionSupport
from ..partition.plan import PartitionSpec, PostgresPartitionPlan
from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresCreateTableSuggestionMixin"]


class PostgresCreateTableSuggestionMixin(PostgresPartitionSuggestionBase):
    """Plan PostgreSQL's CREATE TABLE chain.

    PostgreSQL is a split-layout, transaction-capable backend. The table
    declaration comes first, then its partition child tables (a PostgreSQL
    partition is a table of its own), then the standalone ``CREATE INDEX`` and
    ``COMMENT ON`` statements, and finally the foreign keys, which can only be
    added once both tables exist. A generated key may need a sequence object
    before the table; SERIAL and IDENTITY stay inline in the column.
    """

    #: PostgreSQL adds a foreign key with ``ALTER TABLE ... ADD CONSTRAINT``
    #: after the table exists, so the plan defers it to the last step.
    defers_foreign_keys = True

    def suggest_create_table(self, request: CreateTableRequest) -> CreateTableSuggestion:
        table = request.table
        supported = isinstance(table, Table) and self.supports_create_table()
        partition_request = request.partition
        partition = self._partition_answer(partition_request)
        honoured = (
            (PartitionProperty.TABLE,) if isinstance(table, Table) else ()
        ) + supplied_properties(request)
        if partition is not None and partition.state is not SuggestionValueState.VALUED:
            # A refused/absent build answer is not an honoured partition declaration.
            honoured = tuple(name for name in honoured if str(name) != "partition")
        reports = partition_property_reports(
            request.requested,
            honoured,
            {
                name: (
                    "CREATE TABLE needs an expression Table reference"
                    if str(name) in {str(item) for item in PartitionProperty}
                    else "the requested CREATE TABLE property was not supplied"
                )
                for name in request.requested
            },
        )
        transactional = self.supports_transactional_ddl()
        steps = ()
        layout = None
        generated_key = None
        if supported and has_plan_facts(request):
            layout = self.suggest_create_table_layout(
                CreateTableLayoutRequest(
                    has_indexes=bool(request.indexes),
                    has_comments=bool(request.comments.table or request.comments.columns),
                )
            )
            generated_key_request = request.generated_key
            if generated_key_request is not None and isinstance(
                self, GeneratedKeySuggestionSupport
            ):
                generated_key = self.suggest_generated_key(generated_key_request)
            comments = request.comments
            indexes = request.indexes
            constraints = request.constraints
            foreign_keys = tuple(
                constraint
                for constraint in constraints
                if constraint.kind is ConstraintKind.FOREIGN_KEY
            )
            steps = create_table_steps(
                inline_index=layout.inline_index,
                inline_comment=layout.inline_comment,
                index_count=len(indexes),
                comment_count=((1 if comments.table else 0) + len(comments.columns)),
                foreign_key_count=(len(foreign_keys) if self.defers_foreign_keys else 0),
                generated_key_object=generated_key_object(self, generated_key),
                index_statements=create_index_statements(self, table, indexes),
                comment_statements=comment_statements(self, table, comments),
                foreign_key_statements=(
                    constraint_step_statements(self, table, foreign_keys)
                    if self.defers_foreign_keys
                    else ()
                ),
            )
            steps = self._insert_partition_children(steps, partition_request)
            steps = self._prepend_generated_key_object(steps, generated_key)
        step_count = len(steps) if steps else 1
        single_table_step = len(steps) == 1 and steps[0].role is TableStepRole.TABLE
        return CreateTableSuggestion(
            status=(
                SuggestionAnswerStatus.SATISFIED if supported else SuggestionAnswerStatus.REFUSED
            ),
            state=SuggestionValueState.ABSORBED if supported else SuggestionValueState.ABSENT,
            inline=supported and (not steps or single_table_step),
            transactional_ddl=transactional,
            property_reports=reports,
            steps=steps,
            failure_policy=failure_policy(transactional, step_count),
            advisories=chain_advisories(transactional, step_count),
            layout=layout,
            generated_key=generated_key,
            partition=partition,
        )

    # -- partition -------------------------------------------------------

    def _partition_answer(self, partition: Any) -> Any:
        """The build answer for a carried partition declaration, when one exists."""
        if not isinstance(partition, PartitionBuildRequest):
            return None
        if not isinstance(self, PartitionBuildSuggestionSupport):
            return None
        return self.suggest_partition_build(partition)

    def _insert_partition_children(self, steps: Any, partition: Any) -> Any:
        """Splice the child-table steps right after the parent TABLE step."""
        children = self._partition_child_steps(partition)
        if not children:
            return steps
        ordered = []
        for step in steps:
            ordered.append(step)
            if step.role is TableStepRole.TABLE:
                ordered.extend(children)
        return tuple(ordered)

    def _partition_child_steps(self, partition: Any) -> Tuple[TableStep, ...]:
        """One ``PARTITION_CHILD`` step per partition the carried plan describes.

        PostgreSQL declares the parent with ``PARTITION BY`` and then creates
        every partition as a child table. The plan may arrive as the partition
        request itself, as one of its definitions, or as a concrete spec.
        """
        if partition is None:
            return ()
        candidates: List[Any] = []
        if isinstance(partition, PostgresPartitionPlan):
            candidates.append(partition)
        if isinstance(partition, PartitionBuildRequest):
            candidates.extend(partition.definitions)
        children: List[TableStep] = []
        for candidate in candidates:
            if isinstance(candidate, PostgresPartitionPlan):
                try:
                    specs = tuple(candidate.iter_specs())
                except (TypeError, ValueError):
                    # A policy with no horizon yields no concrete partition.
                    specs = ()
                children.extend(self._partition_child_step(spec) for spec in specs)
                continue
            name: Optional[str] = None
            if isinstance(candidate, str):
                name = candidate
            elif isinstance(candidate, PartitionSpec):
                name = candidate.name
            if name:
                children.append(TableStep(TableStepRole.PARTITION_CHILD, target=str(name)))
        return tuple(children)

    def _partition_child_step(self, spec: PartitionSpec) -> TableStep:
        """One child step: its target name, and its statement when concrete."""
        name = spec.name
        return TableStep(
            TableStepRole.PARTITION_CHILD,
            self._partition_child_statement(spec),
            target=str(name) if name else None,
        )

    def _partition_child_statement(self, spec: PartitionSpec) -> Any:
        """``CREATE TABLE ... PARTITION OF`` for a concrete spec, else ``None``."""
        name = spec.name
        parent = spec.parent
        bounds = dict(spec.bounds or {})
        word = self._suggestion_strategy(spec.method, None)
        if not name or not parent or not bounds or word is None:
            return None
        clause = None
        if spec.child_method:
            clause = self._partition_clause(spec.child_method, spec.child_columns or ())
        from ..expression.statements.ddl.partition import PostgresCreatePartitionStatement

        return PostgresCreatePartitionStatement(
            self,
            partition_name=name,
            parent_table=parent,
            partition_type=word,
            partition_values=bounds,
            partition_clause=clause,
        )

    # -- generated key ---------------------------------------------------

    def _prepend_generated_key_object(self, steps, generated_key):
        """Keep a sequence prelude even when the caller names the sequence.

        ``generated_key_object`` materialises ``CREATE SEQUENCE`` only when the
        answer already names it; a plan whose name is the caller's still has to
        say that a sequence object comes first.
        """
        sequence = generated_key.sequence if generated_key is not None else None
        if sequence is None or not sequence.create:
            return steps
        if steps and steps[0].role is TableStepRole.GENERATED_KEY_OBJECT:
            return steps
        return (TableStep(TableStepRole.GENERATED_KEY_OBJECT, target=sequence.name),) + steps
