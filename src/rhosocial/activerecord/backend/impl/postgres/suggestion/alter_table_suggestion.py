# src/rhosocial/activerecord/backend/impl/postgres/suggestion/alter_table_suggestion.py
"""PostgreSQL's per-operation ALTER TABLE suggestions.

One operation, one request class, one protocol, one method, one value class.
Each method below answers exactly one ``Alter<Operation>Request`` with its own
``Alter<Operation>Suggestion``: there is no aggregate ALTER method, and a
request never carries a bare field the method has to interpret.

The answers are the ones PostgreSQL already gave through the aggregate
contract, now stated per operation:

* columns -- add, drop and rename in place; ``ALTER COLUMN`` for type, default
  and nullability (up to four statements, in dependency order); a requested
  position or reorder is refused with ``REBUILD``;
* indexes -- standalone ``CREATE INDEX`` / ``DROP INDEX`` and the native
  ``ALTER INDEX ... RENAME TO``;
* constraints and the primary key -- ``ALTER TABLE ... ADD/DROP CONSTRAINT``;
  a constraint rename has no expression here, so it is refused;
* comments -- ``COMMENT ON`` (including ``IS NULL`` to clear);
* sequences -- create and drop natively, alter as drop + create;
* table level -- partition changes refused with ``REBUILD``, table options
  refused with ``OTHER_CLAUSE``, rename natively.

PostgreSQL's DDL joins the surrounding transaction, so a multi-step chain
carries ``ATOMIC``; the failure policy and advisories are derived from that
probe, never assumed.  Every answer reports every property the request asked
for, including a refusal (which reports them as not honoured, with its reason).
"""

from __future__ import annotations

from typing import Any, Optional, Tuple

from ....expression.bases import BaseExpression
from ....expression.objects import Index, Sequence, Table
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
    CommentObjectType,
    CreateSequenceStatement,
    DropColumnAction,
    DropIndexStatement,
    DropSequenceStatement,
    DropTableConstraintAction,
    RenameColumnAction,
    RenameTableAction,
)
from ....suggestion import (
    AlterAddColumnRequest,
    AlterAddColumnSuggestion,
    AlterAddConstraintRequest,
    AlterAddConstraintSuggestion,
    AlterAddIndexRequest,
    AlterAddIndexSuggestion,
    AlterAddPrimaryKeyRequest,
    AlterAddPrimaryKeySuggestion,
    AlterAlterSequenceRequest,
    AlterAlterSequenceSuggestion,
    AlterCommentRequest,
    AlterCommentSuggestion,
    AlterCreateSequenceRequest,
    AlterCreateSequenceSuggestion,
    AlterDropColumnRequest,
    AlterDropColumnSuggestion,
    AlterDropConstraintRequest,
    AlterDropConstraintSuggestion,
    AlterDropIndexRequest,
    AlterDropIndexSuggestion,
    AlterDropPrimaryKeyRequest,
    AlterDropPrimaryKeySuggestion,
    AlterDropSequenceRequest,
    AlterDropSequenceSuggestion,
    AlterModifyColumnRequest,
    AlterModifyColumnSuggestion,
    AlterPartitionRequest,
    AlterPartitionSuggestion,
    AlterRenameColumnRequest,
    AlterRenameColumnSuggestion,
    AlterRenameConstraintRequest,
    AlterRenameConstraintSuggestion,
    AlterRenameIndexRequest,
    AlterRenameIndexSuggestion,
    AlterRenameTableRequest,
    AlterRenameTableSuggestion,
    AlterReorderColumnRequest,
    AlterReorderColumnSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableOptionsRequest,
    AlterTableOptionsSuggestion,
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
from ..expression import PostgresAlterIndexActionType, PostgresAlterIndexStatement
from ..expression import PostgresCommentOnStatement

__all__ = ["PostgresAlterTableSuggestionMixin"]


def _requested(request: Any) -> Tuple[str, ...]:
    """The property names the request asked to have reported."""
    return tuple(str(item) for item in request.requested)


def _reports(request: Any, honoured: Tuple[str, ...] = (), reason: str = "") -> Tuple[Any, ...]:
    """One report per requested property, in request order.

    ``honoured`` names the properties the answer actually serves; every other
    requested property is reported as not honoured with ``reason``.
    """
    requested = _requested(request)
    honoured_names = tuple(str(item) for item in honoured)
    reasons = {name: reason for name in requested if name not in honoured_names}
    return suggestion_property_reports(requested, honoured_names, reasons)


def _all_honoured(request: Any) -> Tuple[Any, ...]:
    """Reports that honour every requested property."""
    return _reports(request, _requested(request))


def _refused(
    request: Any,
    value_class: Any,
    *,
    alternatives: Tuple[Any, ...] = (),
    fallbacks: Tuple[Any, ...] = (),
    reason: str,
) -> Any:
    """A refusal that still reports every requested property."""
    return value_class(
        status=SuggestionAnswerStatus.REFUSED,
        state=SuggestionValueState.ABSENT,
        alternatives=alternatives,
        fallbacks=fallbacks,
        reason=reason,
        property_reports=_reports(request, reason=reason),
    )


def _no_action(request: Any, value_class: Any, *, requires_data: bool = False) -> Any:
    """A satisfied answer with nothing to execute (the declarations agree)."""
    return value_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.ABSENT,
        property_reports=_all_honoured(request),
        requires_data=requires_data,
    )


def _valued(
    dialect: Any,
    request: Any,
    value_class: Any,
    steps: Tuple[AlterStep, ...],
    *,
    requires_data: bool = False,
) -> Any:
    """A satisfied answer carrying its ordered, fully materialised chain."""
    transactional = dialect_transactional_ddl(dialect)
    return value_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.VALUED,
        steps=steps,
        failure_policy=failure_policy(transactional, len(steps)),
        advisories=chain_advisories(transactional, len(steps)),
        property_reports=_all_honoured(request),
        requires_data=requires_data,
    )


def _table_of(request: Any) -> Optional[Table]:
    """The request's table when it is a typed expression reference."""
    return request.table if isinstance(request.table, Table) else None


class PostgresAlterTableSuggestionMixin:
    """Answer each ALTER operation through its own typed protocol."""

    # -- columns ---------------------------------------------------------

    def suggest_alter_add_column(self, request: AlterAddColumnRequest) -> AlterAddColumnSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterAddColumnSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if request.declaration is None:
            return _refused(
                request,
                AlterAddColumnSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ADD COLUMN needs the column declaration",
            )
        if request.position is not None:
            return _refused(
                request,
                AlterAddColumnSuggestion,
                fallbacks=(ChangePointFallback.REBUILD,),
                reason=(
                    "PostgreSQL appends a column; it cannot place it at a position. "
                    "Rebuild the table in the wanted column order"
                ),
            )
        if request.if_not_exists and not self.supports_add_column_if_not_exists():
            return _refused(
                request,
                AlterAddColumnSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this PostgreSQL version has no ADD COLUMN IF NOT EXISTS",
            )
        statement = AlterTableStatement(
            self,
            table,
            AddColumnAction(
                self,
                request.declaration,
                if_not_exists=request.if_not_exists or None,
            ),
        )
        return _valued(
            self,
            request,
            AlterAddColumnSuggestion,
            (AlterStep(AlterStepRole.ADD_COLUMN, statement, target=request.declaration.name),),
        )

    def suggest_alter_drop_column(
        self, request: AlterDropColumnRequest
    ) -> AlterDropColumnSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterDropColumnSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if not self.supports_drop_column():
            return _refused(
                request,
                AlterDropColumnSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot drop a column",
            )
        if request.if_exists and not self.supports_drop_column_if_exists():
            return _refused(
                request,
                AlterDropColumnSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this PostgreSQL version has no DROP COLUMN IF EXISTS",
            )
        statement = AlterTableStatement(
            self,
            table,
            DropColumnAction(self, request.name, if_exists=request.if_exists or None),
        )
        return _valued(
            self,
            request,
            AlterDropColumnSuggestion,
            (AlterStep(AlterStepRole.DROP_COLUMN, statement, target=request.name),),
        )

    def suggest_alter_rename_column(
        self, request: AlterRenameColumnRequest
    ) -> AlterRenameColumnSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterRenameColumnSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if not self.supports_rename_column():
            return _refused(
                request,
                AlterRenameColumnSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot rename a column",
            )
        statement = AlterTableStatement(
            self,
            table,
            RenameColumnAction(self, old_name=request.name, new_name=request.new_name),
        )
        return _valued(
            self,
            request,
            AlterRenameColumnSuggestion,
            (AlterStep(AlterStepRole.RENAME_COLUMN, statement, target=request.new_name),),
        )

    def suggest_alter_modify_column(
        self, request: AlterModifyColumnRequest
    ) -> AlterModifyColumnSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterModifyColumnSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        old = request.old_declaration
        new = request.new_declaration
        if not isinstance(old, ColumnDefinition) or not isinstance(new, ColumnDefinition):
            return _refused(
                request,
                AlterModifyColumnSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason=(
                    f"ALTER COLUMN {request.name} needs both the old and the new "
                    "column declaration"
                ),
            )
        if self._alter_column_signature(old) != self._alter_column_signature(new):
            return _refused(
                request,
                AlterModifyColumnSuggestion,
                fallbacks=(ChangePointFallback.REBUILD,),
                reason=(
                    f"column {request.name} changes a property ALTER COLUMN cannot "
                    "express; rebuild the table or send the change as a "
                    "table-constraint or comment change"
                ),
            )
        statements = self._alter_column_statements(table, request.name, old, new)
        requires_data = request.needs_backfill or request.data_change
        if not statements:
            # The declarations agree: there is nothing to execute, which is an
            # absent answer, not a valued chain with an empty payload.
            return _no_action(request, AlterModifyColumnSuggestion, requires_data=requires_data)
        steps = tuple(
            AlterStep(AlterStepRole.MODIFY_COLUMN, statement, target=request.name)
            for statement in statements
        )
        return _valued(
            self, request, AlterModifyColumnSuggestion, steps, requires_data=requires_data
        )

    def _alter_column_signature(self, declaration: ColumnDefinition) -> Tuple[Any, ...]:
        """Everything ``ALTER COLUMN`` cannot change, as a comparable value."""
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
            condition = branch.condition if isinstance(branch, ColumnCheckConstraint) else None
            if callable(condition) and not isinstance(condition, BaseExpression):
                resolved = condition(self)
                constraint_signatures.append((type(branch).__name__, resolved.to_sql()[0]))
            else:
                constraint_signatures.append(
                    (type(branch).__name__, self.format_column_constraint(constraint)[0])
                )
        attributes = tuple(
            attribute.to_sql()[0] if isinstance(attribute, BaseExpression) else str(attribute)
            for attribute in declaration.attributes
        )
        generated = (
            declaration.generated_expression.to_sql()[0]
            if declaration.generated_expression is not None
            else None
        )
        inline_comment = declaration.comment.comment if declaration.comment is not None else None
        return (tuple(constraint_signatures), attributes, generated, inline_comment)

    def _alter_column_statements(
        self,
        table: Table,
        name: str,
        old: ColumnDefinition,
        new: ColumnDefinition,
    ) -> Tuple[BaseExpression, ...]:
        """The ``ALTER COLUMN`` statements for type, default and nullability.

        The old default may not cast to the new type, so it goes first when it
        is being removed.  The new default belongs after the type change,
        because it must be cast in the target type.  Nullability last: it is
        independent of both, and ``SET NOT NULL`` needs the rows to be filled.
        """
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
            isinstance(constraint.branch, ColumnNotNullConstraint) for constraint in old.constraints
        )
        new_not_null = any(
            isinstance(constraint.branch, ColumnNotNullConstraint) for constraint in new.constraints
        )
        statements = []
        if old_default is not None and new_default is None:
            statements.append(
                AlterTableStatement(
                    self,
                    table,
                    AlterColumnAction(self, name, ColumnAlterOperation.DROP_DEFAULT),
                )
            )
        if old.data_type != new.data_type:
            statements.append(
                AlterTableStatement(
                    self,
                    table,
                    AlterColumnAction(
                        self,
                        name,
                        ColumnAlterOperation.SET_DATA_TYPE,
                        new_value=new.data_type,
                    ),
                )
            )
        default_changed = (
            old_default.to_sql() if isinstance(old_default, BaseExpression) else old_default
        ) != (new_default.to_sql() if isinstance(new_default, BaseExpression) else new_default)
        if new_default is not None and default_changed:
            statements.append(
                AlterTableStatement(
                    self,
                    table,
                    AlterColumnAction(
                        self,
                        name,
                        ColumnAlterOperation.SET_DEFAULT,
                        new_value=new_default,
                    ),
                )
            )
        if old_not_null != new_not_null:
            statements.append(
                AlterTableStatement(
                    self,
                    table,
                    AlterColumnAction(
                        self,
                        name,
                        (
                            ColumnAlterOperation.SET_NOT_NULL
                            if new_not_null
                            else ColumnAlterOperation.DROP_NOT_NULL
                        ),
                    ),
                )
            )
        return tuple(statements)

    def suggest_alter_reorder_column(
        self, request: AlterReorderColumnRequest
    ) -> AlterReorderColumnSuggestion:
        return _refused(
            request,
            AlterReorderColumnSuggestion,
            fallbacks=(ChangePointFallback.REBUILD,),
            reason=(
                f"PostgreSQL has no in-place column reorder (column {request.name}); "
                "rebuild the table in the wanted column order"
            ),
        )

    # -- indexes ---------------------------------------------------------

    def suggest_alter_add_index(self, request: AlterAddIndexRequest) -> AlterAddIndexSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterAddIndexSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="CREATE INDEX needs an expression Table reference",
            )
        if not self.supports_create_index():
            return _refused(
                request,
                AlterAddIndexSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot create an index",
            )
        if request.declaration is None:
            return _refused(
                request,
                AlterAddIndexSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="CREATE INDEX needs the index declaration",
            )
        shape = IndexShape(name=request.declaration.name, declaration=request.declaration)
        statements = create_index_statements(self, table, (shape,))
        if not statements:
            return _refused(
                request,
                AlterAddIndexSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="the index declaration could not be materialised",
            )
        return _valued(
            self,
            request,
            AlterAddIndexSuggestion,
            (AlterStep(AlterStepRole.ADD_INDEX, statements[0], target=request.declaration.name),),
        )

    def suggest_alter_drop_index(self, request: AlterDropIndexRequest) -> AlterDropIndexSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterDropIndexSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="DROP INDEX needs an expression Table reference",
            )
        if not self.supports_drop_index():
            return _refused(
                request,
                AlterDropIndexSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot drop an index",
            )
        if request.if_exists and not self.supports_index_if_exists():
            return _refused(
                request,
                AlterDropIndexSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend has no DROP INDEX IF EXISTS",
            )
        statement = DropIndexStatement(
            self,
            index=Index(self, request.name),
            table=table,
            if_exists=request.if_exists,
        )
        return _valued(
            self,
            request,
            AlterDropIndexSuggestion,
            (AlterStep(AlterStepRole.DROP_INDEX, statement, target=request.name),),
        )

    def suggest_alter_rename_index(
        self, request: AlterRenameIndexRequest
    ) -> AlterRenameIndexSuggestion:
        statement = PostgresAlterIndexStatement(
            self,
            request.name,
            PostgresAlterIndexActionType.RENAME_TO,
            new_name=request.new_name,
        )
        return _valued(
            self,
            request,
            AlterRenameIndexSuggestion,
            (AlterStep(AlterStepRole.ADD_INDEX, statement, target=request.new_name),),
        )

    # -- constraints and the primary key ---------------------------------

    def suggest_alter_add_constraint(
        self, request: AlterAddConstraintRequest
    ) -> AlterAddConstraintSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterAddConstraintSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if not self.supports_add_constraint():
            return _refused(
                request,
                AlterAddConstraintSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot add a table constraint",
            )
        if request.declaration is None:
            return _refused(
                request,
                AlterAddConstraintSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ADD CONSTRAINT needs the constraint declaration",
            )
        statement = AlterTableStatement(
            self, table, AddTableConstraintAction(self, request.declaration)
        )
        return _valued(
            self,
            request,
            AlterAddConstraintSuggestion,
            (AlterStep(AlterStepRole.ADD_CONSTRAINT, statement),),
        )

    def suggest_alter_drop_constraint(
        self, request: AlterDropConstraintRequest
    ) -> AlterDropConstraintSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterDropConstraintSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if not self.supports_drop_constraint():
            return _refused(
                request,
                AlterDropConstraintSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot drop a table constraint",
            )
        if request.name is None and request.old_declaration is None:
            return _refused(
                request,
                AlterDropConstraintSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="DROP CONSTRAINT needs the constraint name or its declaration",
            )
        statement = AlterTableStatement(
            self,
            table,
            DropTableConstraintAction(
                self,
                constraint_name=request.name,
                constraint=request.old_declaration,
            ),
        )
        return _valued(
            self,
            request,
            AlterDropConstraintSuggestion,
            (AlterStep(AlterStepRole.DROP_CONSTRAINT, statement, target=request.name),),
        )

    def suggest_alter_rename_constraint(
        self, request: AlterRenameConstraintRequest
    ) -> AlterRenameConstraintSuggestion:
        return _refused(
            request,
            AlterRenameConstraintSuggestion,
            fallbacks=(ChangePointFallback.SEPARATE_STATEMENT,),
            reason=(
                "no table-constraint rename expression exists; rename the "
                f"constraint {request.name} to {request.new_name} in its own statement"
            ),
        )

    def suggest_alter_add_primary_key(
        self, request: AlterAddPrimaryKeyRequest
    ) -> AlterAddPrimaryKeySuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterAddPrimaryKeySuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if not self.supports_primary_key_constraint():
            return _refused(
                request,
                AlterAddPrimaryKeySuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot add a primary key",
            )
        if request.declaration is None:
            return _refused(
                request,
                AlterAddPrimaryKeySuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ADD PRIMARY KEY needs the constraint declaration",
            )
        statement = AlterTableStatement(
            self, table, AddTableConstraintAction(self, request.declaration)
        )
        return _valued(
            self,
            request,
            AlterAddPrimaryKeySuggestion,
            (AlterStep(AlterStepRole.ADD_CONSTRAINT, statement),),
        )

    def suggest_alter_drop_primary_key(
        self, request: AlterDropPrimaryKeyRequest
    ) -> AlterDropPrimaryKeySuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterDropPrimaryKeySuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if request.name is None and request.old_declaration is None:
            return _refused(
                request,
                AlterDropPrimaryKeySuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="DROP PRIMARY KEY needs the constraint name or its declaration",
            )
        statement = AlterTableStatement(
            self,
            table,
            DropTableConstraintAction(
                self,
                constraint_name=request.name,
                constraint=request.old_declaration,
            ),
        )
        return _valued(
            self,
            request,
            AlterDropPrimaryKeySuggestion,
            (AlterStep(AlterStepRole.DROP_CONSTRAINT, statement, target=request.name),),
        )

    # -- comments --------------------------------------------------------

    def suggest_alter_comment(self, request: AlterCommentRequest) -> AlterCommentSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterCommentSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="COMMENT ON needs an expression Table reference",
            )
        if (
            request.new_text is None
            and not request.clear
            and request.change is not TableObjectOperation.DROP
        ):
            return _refused(
                request,
                AlterCommentSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason=(
                    "a comment change must supply the new text, clear=True, " "or a DROP operation"
                ),
            )
        column = request.column if request.target is CommentTarget.COLUMN else None
        text = None
        if not request.clear and request.change is not TableObjectOperation.DROP:
            text = request.new_text
        statement = PostgresCommentOnStatement(
            self,
            CommentObjectType.COLUMN if column else CommentObjectType.TABLE,
            table,
            text,
            column=column,
        )
        return _valued(
            self,
            request,
            AlterCommentSuggestion,
            (AlterStep(AlterStepRole.COMMENT, statement, target=column or "table"),),
        )

    # -- sequences -------------------------------------------------------

    def suggest_alter_create_sequence(
        self, request: AlterCreateSequenceRequest
    ) -> AlterCreateSequenceSuggestion:
        if not self.supports_create_sequence():
            return _refused(
                request,
                AlterCreateSequenceSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot create a sequence",
            )
        if not request.name:
            return _refused(
                request,
                AlterCreateSequenceSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="CREATE SEQUENCE needs the sequence name",
            )
        statement = CreateSequenceStatement(
            self, Sequence(self, request.name), owned_by=request.owned_by
        )
        return _valued(
            self,
            request,
            AlterCreateSequenceSuggestion,
            (AlterStep(AlterStepRole.SEQUENCE_CREATE, statement, target=request.name),),
        )

    def suggest_alter_drop_sequence(
        self, request: AlterDropSequenceRequest
    ) -> AlterDropSequenceSuggestion:
        if not self.supports_drop_sequence():
            return _refused(
                request,
                AlterDropSequenceSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot drop a sequence",
            )
        statement = DropSequenceStatement(
            self, Sequence(self, request.name), if_exists=request.if_exists
        )
        return _valued(
            self,
            request,
            AlterDropSequenceSuggestion,
            (AlterStep(AlterStepRole.SEQUENCE_DROP, statement, target=request.name),),
        )

    def suggest_alter_alter_sequence(
        self, request: AlterAlterSequenceRequest
    ) -> AlterAlterSequenceSuggestion:
        if not (self.supports_drop_sequence() and self.supports_create_sequence()):
            return _refused(
                request,
                AlterAlterSequenceSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot drop and recreate a sequence",
            )
        target = request.new_name or request.name
        steps = (
            AlterStep(
                AlterStepRole.SEQUENCE_DROP,
                DropSequenceStatement(self, Sequence(self, request.name)),
                target=request.name,
            ),
            AlterStep(
                AlterStepRole.SEQUENCE_CREATE,
                CreateSequenceStatement(self, Sequence(self, target)),
                target=target,
            ),
        )
        return _valued(self, request, AlterAlterSequenceSuggestion, steps)

    # -- table level -----------------------------------------------------

    def suggest_alter_partition(self, request: AlterPartitionRequest) -> AlterPartitionSuggestion:
        return _refused(
            request,
            AlterPartitionSuggestion,
            fallbacks=(ChangePointFallback.REBUILD,),
            reason=(
                "PostgreSQL cannot change a table's partition scheme in place; "
                "rebuild the table with the new partitioning and copy its rows"
            ),
        )

    def suggest_alter_table_options(
        self, request: AlterTableOptionsRequest
    ) -> AlterTableOptionsSuggestion:
        return _refused(
            request,
            AlterTableOptionsSuggestion,
            fallbacks=(ChangePointFallback.OTHER_CLAUSE,),
            reason="PostgreSQL table options have no portable ALTER expression",
        )

    def suggest_alter_rename_table(
        self, request: AlterRenameTableRequest
    ) -> AlterRenameTableSuggestion:
        table = _table_of(request)
        if table is None:
            return _refused(
                request,
                AlterRenameTableSuggestion,
                fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
                reason="ALTER TABLE needs an expression Table reference",
            )
        if not self.supports_rename_table():
            return _refused(
                request,
                AlterRenameTableSuggestion,
                fallbacks=(ChangePointFallback.MIGRATION,),
                reason="this backend cannot rename a table",
            )
        statement = AlterTableStatement(
            self, table, RenameTableAction(self, table.name, request.new_name)
        )
        return _valued(
            self,
            request,
            AlterRenameTableSuggestion,
            (AlterStep(AlterStepRole.RENAME_TABLE, statement, target=request.new_name),),
        )
