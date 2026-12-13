# src/rhosocial/activerecord/backend/impl/postgres/suggestion/alter_table_suggestion.py
"""PostgreSQL's ALTER TABLE plan.

PostgreSQL adds, drops and renames a column in place, and alters a column's
type, default and nullability through ``ALTER COLUMN``.  It creates and drops
indexes as standalone statements, adds and drops constraints inside
``ALTER TABLE``, comments on a table or a column, creates and drops sequences
and renames the table.  Its DDL joins the surrounding transaction, so a
multi-step chain can claim ``ATOMIC``.

The in-place changes PostgreSQL cannot spell are refused with the route they
need instead: a column move (PostgreSQL fixes the column order at CREATE TABLE
time, so the table is rebuilt), a partition-scheme change (``PARTITION BY`` is
fixed at CREATE TABLE time, so the table is rebuilt) and table options (there
is no portable ALTER expression).  A column property ``ALTER COLUMN`` cannot
express -- a generated expression, a column-level constraint other than
NOT NULL/DEFAULT, or an inline comment -- is refused rather than silently
dropped.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ....expression.bases import BaseExpression
from ....expression.objects import Index, Sequence, Table
from ....expression.statements import CommentObjectType
from ....suggestion import (
    AlterStep,
    AlterStepRole,
    AlterTableSuggestion,
    ChangePointFallback,
    CommentTarget,
    IndexShape,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableObjectOperation,
    chain_advisories,
    create_index_statements,
    dialect_transactional_ddl,
    failure_policy,
    suggestion_property_reports,
)
from ..expression import PostgresCommentOnStatement

if TYPE_CHECKING:  # pragma: no cover
    from ....suggestion import AlterTableRequest

__all__ = ["PostgresAlterTableSuggestionMixin"]


class PostgresAlterTableSuggestionMixin:
    """Answer PostgreSQL's in-place ALTER chain, or the route it needs instead."""

    def suggest_alter_table(self, request: "AlterTableRequest") -> AlterTableSuggestion:
        if not isinstance(request.table, Table):
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if request.table_options is not None:
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.OTHER_CLAUSE,),
                reason="PostgreSQL table options have no portable ALTER expression",
            )
        for column in request.columns:
            if column.operation is TableObjectOperation.REORDER:
                return AlterTableSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    alternatives=(ChangePointFallback.REBUILD,),
                    reason=(
                        f"PostgreSQL has no in-place column reorder (column {column.name}); "
                        "rebuild the table in the wanted column order"
                    ),
                )
        if request.partition is not None:
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.REBUILD,),
                reason=(
                    "PostgreSQL cannot change a table's partition scheme in place; "
                    "rebuild the table with the new partitioning and copy its rows"
                ),
            )
        for comment in request.comments:
            if (
                comment.new_text is None
                and not comment.clear
                and comment.operation is not TableObjectOperation.DROP
            ):
                return AlterTableSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                    reason=(
                        "a comment change must supply the new text, clear=True, "
                        "or a DROP operation"
                    ),
                )
        for sequence in request.sequences:
            target = sequence.new_name or sequence.name
            if sequence.operation is not TableObjectOperation.DROP and not target:
                return AlterTableSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                    reason="a sequence change needs the sequence name",
                )

        from ....expression.statements import (
            AddColumnAction,
            AddTableConstraintAction,
            AlterColumnAction,
            AlterTableStatement,
            ColumnAlterOperation,
            ColumnCheckConstraint,
            ColumnDefaultConstraint,
            ColumnDefinition,
            ColumnNotNullConstraint,
            ColumnNullableConstraint,
            CreateSequenceStatement,
            DropColumnAction,
            DropIndexStatement,
            DropSequenceStatement,
            DropTableConstraintAction,
            RenameColumnAction,
            RenameTableAction,
        )

        table = request.table
        sequence_create = []
        drops = []
        changes = []
        additions = []
        comments = []
        sequence_drop = []
        rename = []

        for sequence in request.sequences:
            target = sequence.new_name or sequence.name
            if sequence.operation is TableObjectOperation.DROP:
                sequence_drop.append(
                    AlterStep(
                        AlterStepRole.SEQUENCE_DROP,
                        DropSequenceStatement(self, Sequence(self, sequence.name)),
                        target=sequence.name,
                    )
                )
            elif sequence.operation is TableObjectOperation.CREATE:
                sequence_create.append(
                    AlterStep(
                        AlterStepRole.SEQUENCE_CREATE,
                        CreateSequenceStatement(self, Sequence(self, target)),
                        target=target,
                    )
                )
            else:
                sequence_drop.append(
                    AlterStep(
                        AlterStepRole.SEQUENCE_DROP,
                        DropSequenceStatement(self, Sequence(self, sequence.name)),
                        target=sequence.name,
                    )
                )
                sequence_create.append(
                    AlterStep(
                        AlterStepRole.SEQUENCE_CREATE,
                        CreateSequenceStatement(self, Sequence(self, target)),
                        target=target,
                    )
                )

        for column in request.columns:
            if column.operation is TableObjectOperation.DROP:
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_COLUMN,
                        AlterTableStatement(self, table, DropColumnAction(self, column.name)),
                        target=column.name,
                    )
                )
            elif column.operation is TableObjectOperation.RENAME:
                changes.append(
                    AlterStep(
                        AlterStepRole.RENAME_COLUMN,
                        AlterTableStatement(
                            self,
                            table,
                            RenameColumnAction(
                                self,
                                old_name=column.name,
                                new_name=column.new_name,
                            ),
                        ),
                        target=column.new_name,
                    )
                )
            elif column.operation is TableObjectOperation.CREATE:
                statement = None
                if column.new_declaration is not None:
                    statement = AlterTableStatement(
                        self,
                        table,
                        AddColumnAction(self, column.new_declaration),
                    )
                additions.append(AlterStep(AlterStepRole.ADD_COLUMN, statement, target=column.name))
            elif column.operation is TableObjectOperation.ALTER:
                old = column.old_declaration
                new = column.new_declaration
                if not isinstance(old, ColumnDefinition) or not isinstance(new, ColumnDefinition):
                    return AlterTableSuggestion(
                        status=SuggestionAnswerStatus.REFUSED,
                        state=SuggestionValueState.ABSENT,
                        alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                        reason=(
                            f"ALTER COLUMN {column.name} needs both the old and the new "
                            "column declaration"
                        ),
                    )
                # The signature of everything ALTER COLUMN cannot change.  Two
                # declarations that match here differ only in type, default or
                # nullability, which are the properties this backend can alter.
                signatures = []
                for declaration in (old, new):
                    constraint_signatures = []
                    for constraint in declaration.constraints:
                        branch = constraint.branch
                        if isinstance(
                            branch,
                            (
                                ColumnNotNullConstraint,
                                ColumnNullableConstraint,
                                ColumnDefaultConstraint,
                            ),
                        ):
                            continue
                        condition = (
                            branch.condition
                            if isinstance(branch, ColumnCheckConstraint)
                            else None
                        )
                        if callable(condition) and not isinstance(condition, BaseExpression):
                            resolved = condition(self)
                            constraint_signatures.append(
                                (type(branch).__name__, resolved.to_sql()[0])
                            )
                        else:
                            constraint_signatures.append(
                                (
                                    type(branch).__name__,
                                    self.format_column_constraint(constraint)[0],
                                )
                            )
                    attributes = tuple(
                        attribute.to_sql()[0]
                        if isinstance(attribute, BaseExpression)
                        else str(attribute)
                        for attribute in declaration.attributes
                    )
                    generated = (
                        declaration.generated_expression.to_sql()[0]
                        if declaration.generated_expression is not None
                        else None
                    )
                    inline_comment = (
                        declaration.comment.comment if declaration.comment is not None else None
                    )
                    signatures.append(
                        (tuple(constraint_signatures), attributes, generated, inline_comment)
                    )
                if signatures[0] != signatures[1]:
                    return AlterTableSuggestion(
                        status=SuggestionAnswerStatus.REFUSED,
                        state=SuggestionValueState.ABSENT,
                        alternatives=(ChangePointFallback.REBUILD,),
                        reason=(
                            f"column {column.name} changes a property ALTER COLUMN cannot "
                            "express; rebuild the table or send the change as a "
                            "table-constraint or comment change"
                        ),
                    )
                old_default = next(
                    (
                        constraint.branch.value
                        for constraint in old.constraints
                        if isinstance(constraint.branch, ColumnDefaultConstraint)
                    ),
                    None,
                )
                new_default = next(
                    (
                        constraint.branch.value
                        for constraint in new.constraints
                        if isinstance(constraint.branch, ColumnDefaultConstraint)
                    ),
                    None,
                )
                old_not_null = any(
                    isinstance(constraint.branch, ColumnNotNullConstraint)
                    for constraint in old.constraints
                )
                new_not_null = any(
                    isinstance(constraint.branch, ColumnNotNullConstraint)
                    for constraint in new.constraints
                )
                alter_statements = []
                # The old default may not cast to the new type, so it goes
                # first when it is being removed.  The new default belongs
                # after the type change, because it must be cast in the target
                # type.  Nullability last: it is independent of both, and SET
                # NOT NULL needs the rows to be filled.
                if old_default is not None and new_default is None:
                    alter_statements.append(
                        AlterTableStatement(
                            self,
                            table,
                            AlterColumnAction(
                                self,
                                column.name,
                                ColumnAlterOperation.DROP_DEFAULT,
                            ),
                        )
                    )
                if old.data_type != new.data_type:
                    alter_statements.append(
                        AlterTableStatement(
                            self,
                            table,
                            AlterColumnAction(
                                self,
                                column.name,
                                ColumnAlterOperation.SET_DATA_TYPE,
                                new_value=new.data_type,
                            ),
                        )
                    )
                default_changed = (
                    old_default.to_sql()
                    if isinstance(old_default, BaseExpression)
                    else old_default
                ) != (
                    new_default.to_sql()
                    if isinstance(new_default, BaseExpression)
                    else new_default
                )
                if new_default is not None and default_changed:
                    alter_statements.append(
                        AlterTableStatement(
                            self,
                            table,
                            AlterColumnAction(
                                self,
                                column.name,
                                ColumnAlterOperation.SET_DEFAULT,
                                new_value=new_default,
                            ),
                        )
                    )
                if old_not_null != new_not_null:
                    alter_statements.append(
                        AlterTableStatement(
                            self,
                            table,
                            AlterColumnAction(
                                self,
                                column.name,
                                (
                                    ColumnAlterOperation.SET_NOT_NULL
                                    if new_not_null
                                    else ColumnAlterOperation.DROP_NOT_NULL
                                ),
                            ),
                        )
                    )
                changes.extend(
                    AlterStep(AlterStepRole.MODIFY_COLUMN, statement, target=column.name)
                    for statement in alter_statements
                )

        for index in request.indexes:
            if index.operation is TableObjectOperation.DROP:
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_INDEX,
                        DropIndexStatement(self, index=Index(self, index.name), table=table),
                        target=index.name,
                    )
                )
                continue
            if index.operation in (
                TableObjectOperation.ALTER,
                TableObjectOperation.RENAME,
            ):
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_INDEX,
                        DropIndexStatement(self, index=Index(self, index.name), table=table),
                        target=index.name,
                    )
                )
            statement = None
            if index.declaration is not None:
                shape = IndexShape(
                    name=index.declaration.name,
                    declaration=index.declaration,
                )
                built = create_index_statements(self, table, (shape,))
                statement = built[0] if built else None
            additions.append(
                AlterStep(AlterStepRole.ADD_INDEX, statement, target=index.new_name or index.name)
            )

        for constraint in request.constraints:
            target = constraint.name or str(constraint.kind)
            if constraint.operation is TableObjectOperation.DROP:
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_CONSTRAINT,
                        AlterTableStatement(
                            self,
                            table,
                            DropTableConstraintAction(
                                self,
                                constraint_name=constraint.name,
                                constraint=constraint.old_declaration,
                            ),
                        ),
                        target=target,
                    )
                )
                continue
            if constraint.operation in (
                TableObjectOperation.ALTER,
                TableObjectOperation.RENAME,
            ):
                drops.append(
                    AlterStep(
                        AlterStepRole.DROP_CONSTRAINT,
                        AlterTableStatement(
                            self,
                            table,
                            DropTableConstraintAction(
                                self,
                                constraint_name=constraint.name,
                                constraint=constraint.old_declaration,
                            ),
                        ),
                        target=target,
                    )
                )
            statement = None
            if constraint.declaration is not None:
                statement = AlterTableStatement(
                    self, table, AddTableConstraintAction(self, constraint.declaration)
                )
            additions.append(
                AlterStep(
                    AlterStepRole.ADD_CONSTRAINT,
                    statement,
                    target=constraint.new_name or target,
                )
            )

        if request.primary_key is not None:
            primary = request.primary_key
            target = primary.name or str(primary.kind)
            statement = None
            if primary.old_declaration is not None:
                statement = AlterTableStatement(
                    self,
                    table,
                    DropTableConstraintAction(
                        self,
                        constraint_name=primary.name,
                        constraint=primary.old_declaration,
                    ),
                )
            drops.append(AlterStep(AlterStepRole.DROP_CONSTRAINT, statement, target=target))
            statement = None
            if primary.declaration is not None:
                statement = AlterTableStatement(
                    self, table, AddTableConstraintAction(self, primary.declaration)
                )
            additions.append(AlterStep(AlterStepRole.ADD_CONSTRAINT, statement, target=target))

        for comment in request.comments:
            target = comment.column or "table"
            comment_column = comment.column if comment.target is CommentTarget.COLUMN else None
            text = None
            if not comment.clear and comment.operation is not TableObjectOperation.DROP:
                text = comment.new_text
            statement = PostgresCommentOnStatement(
                self,
                CommentObjectType.COLUMN if comment_column else CommentObjectType.TABLE,
                table,
                text,
                column=comment_column,
            )
            comments.append(AlterStep(AlterStepRole.COMMENT, statement, target=target))

        if request.rename:
            rename.append(
                AlterStep(
                    AlterStepRole.RENAME_TABLE,
                    AlterTableStatement(
                        self,
                        table,
                        RenameTableAction(self, table.name, request.rename),
                    ),
                    target=request.rename,
                )
            )

        steps = tuple(
            sequence_create + drops + changes + additions + comments + sequence_drop + rename
        )
        requires_data = any(
            column.needs_backfill or column.data_change for column in request.columns
        )
        transactional = dialect_transactional_ddl(self)
        honoured = tuple(item.value for item in request.requested)
        if not steps:
            # The shapes described a change but its declarations agree: there
            # is nothing to execute, which is an absent answer, not a valued
            # chain with an empty payload.
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.SATISFIED,
                state=SuggestionValueState.ABSENT,
                property_reports=suggestion_property_reports(honoured, honoured),
                requires_data=requires_data,
            )
        payload = tuple(step.statement for step in steps if step.statement is not None)
        if len(payload) != len(steps):
            return AlterTableSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason=(
                    "some planned steps have no expression payload; "
                    "supply the declarations those steps need"
                ),
            )
        return AlterTableSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            steps=steps,
            statements=payload,
            ordered=True,
            failure_policy=failure_policy(transactional, len(steps) or 1),
            advisories=chain_advisories(transactional, len(steps) or 1),
            property_reports=suggestion_property_reports(honoured, honoured),
            requires_data=requires_data,
        )
