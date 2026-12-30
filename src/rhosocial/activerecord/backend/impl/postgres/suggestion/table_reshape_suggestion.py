# src/rhosocial/activerecord/backend/impl/postgres/suggestion/table_reshape_suggestion.py
"""PostgreSQL's table-reshape, table-swap and data-copy answers.

PostgreSQL reshapes a table by constructing a staging table, copying the rows in
chunks and swapping the names inside one transaction.  The swap is two
``ALTER TABLE ... RENAME TO`` statements; PostgreSQL commits DDL with the
surrounding transaction, so the window between the two renames is zero.
Rows move with ``INSERT ... SELECT``, whose batches the ActiveRecord layer
creates from the chunk key and batch size this answer names.  A partition
target is attached with ``ALTER TABLE ... ATTACH PARTITION``; PostgreSQL has
no ``EXCHANGE PARTITION`` form, so the copy reports an attach, never an
exchange.

Some ``ALTER COLUMN ... SET DATA TYPE`` changes can be spelled completely as
an in-place rewrite.  Only a request that names the column mappings and the
target declarations supplies enough facts to form that chain; every other
reshape falls back to the shadow route.  A partition-scheme conversion is
always shadow.

A supplied dependent object cannot be retargeted by the two renames: a
PostgreSQL dependency follows the old table's OID to the backup, not the new
table under the old name.  The answer therefore reports ``FOLLOW`` only when
no dependents were supplied and refuses -- rather than silently pointing them
at the backup -- otherwise.
"""

from __future__ import annotations

from dataclasses import replace

from ....dialect.protocols import TransactionalDDLSupport
from ....expression import BaseExpression
from ....expression.objects import Table, View
from ....expression.statements import CreateTableStatement
from ....expression.statements.ddl_table import ColumnDefinition
from ..partition.plan import PartitionSpec
from ....suggestion import (
    ChangePointFallback,
    DataCopyRequest,
    DataCopyRoute,
    DataCopySuggestion,
    DependentObject,
    DependentsPolicy,
    IdentityPolicy,
    NativeRebuildPlan,
    ReshapeMode,
    ReshapeRoute,
    ReshapeStep,
    ReshapeStepRole,
    ReshapeStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    SwapStrategy,
    TableReshapeRequest,
    TableReshapeSuggestion,
    TableSwapRequest,
    TableSwapSuggestion,
    suggestion_property_reports,
)

__all__ = ["PostgresTableReshapeSuggestionMixin"]


class PostgresTableReshapeSuggestionMixin:
    """Answer PostgreSQL's shadow reshape, swap and copy decisions."""

    def suggest_table_reshape(
        self, request: TableReshapeRequest
    ) -> TableReshapeSuggestion:
        from ....expression.statements import (
            AlterColumnAction,
            AlterTableStatement,
            ColumnAlterOperation,
            CreateTableLikeStatement,
            RenameColumnAction,
        )

        requested = tuple(str(item) for item in request.requested)
        if not all(isinstance(item, Table) for item in request.sources + request.targets):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=ReshapeRoute.SHADOW,
                dependents_policy=DependentsPolicy.UNKNOWN,
                reason="a table reshape needs expression Table references",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
                property_reports=suggestion_property_reports(requested, ()),
            )

        # A split carries one source over several new targets, each with its
        # own staging table and new-name swap.  A single partition description
        # cannot serve all of those targets, so a partition split is refused
        # rather than attaching every branch to the same bounds.
        if (
            request.mode is ReshapeMode.SPLIT
            and request.target_partition is not None
        ):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=ReshapeRoute.SPLIT_MERGE,
                dependents_policy=DependentsPolicy.UNKNOWN,
                reason=(
                    "a split names one partition description for every branch; "
                    "issue one reshape per target so each branch carries its "
                    "own FOR VALUES bounds"
                ),
                alternatives=(
                    ChangePointFallback.MIGRATION,
                    ChangePointFallback.SUPPLY_DECLARATION,
                ),
                property_reports=suggestion_property_reports(requested, ()),
            )

        # A shape-preserving reshape swaps the staging successor into the old
        # table's own name, which is the whole point of the two renames.  A
        # target declaration under a different name describes a new table, a
        # case the swap protocol cannot spell as one old-to-new replacement.
        if (
            request.mode is ReshapeMode.RESHAPE
            and (
                request.targets[0].name != request.sources[0].name
                or request.targets[0].schema_name != request.sources[0].schema_name
            )
        ):
            return TableReshapeSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                mode=request.mode,
                route=ReshapeRoute.SHADOW,
                dependents_policy=DependentsPolicy.UNKNOWN,
                reason=(
                    "a reshape leaves the table under its old name; the target "
                    "declaration must name the same table, otherwise the change "
                    "is a create/rename migration of its own"
                ),
                alternatives=(
                    ChangePointFallback.MIGRATION,
                    ChangePointFallback.SUPPLY_DECLARATION,
                ),
                property_reports=suggestion_property_reports(requested, ()),
            )

        # The native route needs an in-place chain that can be spelled from
        # the request: one source, no partition conversion, the column
        # mappings and the target declarations.  A request that lacks any of
        # these falls through to the shadow route instead of guessing.
        if (
            request.mode is ReshapeMode.RESHAPE
            and request.strategy is ReshapeStrategy.NATIVE
            and request.target_partition is None
        ):
            declaration = request.target_declarations[0] if request.target_declarations else None
            if isinstance(declaration, CreateTableStatement):
                columns = declaration.columns
            elif isinstance(declaration, (tuple, list)):
                columns = declaration
            else:
                columns = None
            mapping = request.column_mappings[0] if request.column_mappings else ()
            native_statements = []
            if mapping and columns:
                by_name = {}
                for column in columns:
                    if isinstance(column, ColumnDefinition):
                        name = column.name
                    elif isinstance(column, str):
                        name = column
                    else:
                        name = None
                    if name:
                        by_name[name] = column
                for source_name, target_name in mapping:
                    column = by_name.get(target_name) or by_name.get(source_name)
                    data_type = column.data_type if isinstance(column, ColumnDefinition) else None
                    if data_type is None:
                        native_statements = []
                        break
                    table = request.sources[0]
                    if source_name != target_name:
                        native_statements.append(
                            AlterTableStatement(
                                self,
                                table,
                                RenameColumnAction(self, source_name, target_name),
                            )
                        )
                    native_statements.append(
                        AlterTableStatement(
                            self,
                            table,
                            AlterColumnAction(
                                self,
                                target_name,
                                ColumnAlterOperation.SET_DATA_TYPE,
                                new_value=data_type,
                            ),
                        )
                    )
            if native_statements:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.SATISFIED,
                    state=SuggestionValueState.VALUED,
                    mode=request.mode,
                    route=ReshapeRoute.NATIVE,
                    native=NativeRebuildPlan(
                        statements=tuple(native_statements),
                        atomic=True,
                        online=False,
                        locks="ACCESS EXCLUSIVE",
                        space="size of the table",
                        rollback_statements=(),
                        reason=(
                            "PostgreSQL rewrites the table in place for "
                            "ALTER COLUMN ... SET DATA TYPE"
                        ),
                    ),
                    requires_quiesce=True,
                    requires_data=False,
                    dependents_policy=DependentsPolicy.FOLLOW,
                    property_reports=suggestion_property_reports(
                        requested,
                        tuple(
                            name
                            for name in requested
                            if name in {"route", "native", "dependents"}
                        ),
                    ),
                )

        dependent_drops = []
        dependent_recreates = []
        if request.dependents:
            from ....expression.statements import (
                CreateViewStatement,
                DropViewStatement,
                QueryStatement,
            )

            for dependent in request.dependents:
                if (
                    not isinstance(dependent, DependentObject)
                    or dependent.kind != "view"
                    or not isinstance(dependent.definition, QueryStatement)
                ):
                    return TableReshapeSuggestion(
                        status=SuggestionAnswerStatus.REFUSED,
                        state=SuggestionValueState.ABSENT,
                        mode=request.mode,
                        route=ReshapeRoute.SHADOW,
                        dependents_policy=DependentsPolicy.BLOCK,
                        reason=(
                            "PostgreSQL can rebuild a dependent view only from a "
                            "DependentObject(kind='view', definition=<QueryStatement>); "
                            "any other dependent is blocked rather than followed"
                        ),
                        alternatives=(
                            ChangePointFallback.AUTHORISED_PLAN,
                            ChangePointFallback.MIGRATION,
                        ),
                        property_reports=suggestion_property_reports(requested, ()),
                    )
                dependent_drops.append(
                    DropViewStatement(self, view=View(self, dependent.name))
                )
                dependent_recreates.append(
                    CreateViewStatement(
                        self,
                        view=View(self, dependent.name),
                        query=dependent.definition,
                    )
                )

        route = (
            ReshapeRoute.SHADOW
            if request.mode is ReshapeMode.RESHAPE
            else ReshapeRoute.SPLIT_MERGE
        )
        swaps = []
        copies = []
        create_steps = []
        copy_steps = []
        staging_slots = []
        for index, target in enumerate(request.targets):
            staging_name = (
                request.staging_names[index]
                if index < len(request.staging_names)
                else f"{target.name}_staging"
            )
            staging = Table(self, staging_name, schema_name=target.schema_name)
            declaration = (
                request.target_declarations[index]
                if index < len(request.target_declarations)
                else None
            )
            if isinstance(declaration, CreateTableStatement):
                columns = declaration.columns
            elif isinstance(declaration, (tuple, list)):
                columns = declaration
            else:
                columns = None
            if columns:
                if isinstance(declaration, CreateTableStatement):
                    create = CreateTableStatement(
                        self,
                        staging,
                        list(columns),
                        indexes=list(declaration.indexes or ()),
                        table_constraints=list(declaration.table_constraints or ()),
                        temporary=declaration.temporary,
                        inherits=list(declaration.inherits or ()),
                        tablespace=declaration.tablespace,
                        storage_options=declaration.storage_options,
                        partition=(
                            declaration.partition
                            if request.target_partition is None
                            else None
                        ),
                        table_options=declaration.table_options,
                    )
                else:
                    create = CreateTableStatement(
                        self,
                        staging,
                        list(columns),
                        temporary=False,
                    )
            else:
                create = CreateTableLikeStatement(
                    self,
                    staging,
                    request.sources[0],
                    like_options={"including": ["ALL"]},
                )
            create_steps.append(
                ReshapeStep(
                    ReshapeStepRole.CREATE_STAGING, create, target=staging_name
                )
            )
            staging_slots.append((staging_name, staging, target))

        if request.mode is ReshapeMode.SPLIT:
            pairs = [
                (
                    index,
                    request.sources[0],
                    target,
                    request.split_rules[index] if index < len(request.split_rules) else None,
                )
                for index, target in enumerate(request.targets)
            ]
        elif request.mode is ReshapeMode.MERGE:
            pairs = [
                (
                    0,
                    source,
                    request.targets[0],
                    request.merge_rules[index] if index < len(request.merge_rules) else None,
                )
                for index, source in enumerate(request.sources)
            ]
        else:
            pairs = [(0, request.sources[0], request.targets[0], None)]

        for target_index, source, _target, source_filter in pairs:
            staging_name, staging, _ = staging_slots[target_index]
            mapping = (
                request.column_mappings[target_index]
                if target_index < len(request.column_mappings)
                else ()
            )
            copy = self.suggest_data_copy(
                DataCopyRequest(
                    source=source,
                    target=staging,
                    columns=mapping,
                    chunk_key=tuple(name for name, _ in mapping) or ("ctid",),
                    batch_size=None,
                    source_filter=source_filter,
                    # A split names one partition description for several
                    # targets; the refusal above keeps that case out.
                    target_partition=request.target_partition,
                    online=request.online,
                    preserve_identity=False,
                )
            )
            if copy.state is not SuggestionValueState.VALUED:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    dependents_policy=DependentsPolicy.BLOCK,
                    reason=f"the copy phase was refused: {copy.reason}",
                    alternatives=copy.alternatives
                    or (ChangePointFallback.SUPPLY_DECLARATION,),
                    property_reports=suggestion_property_reports(requested, ()),
                )
            copies.append(copy)
            for statement in copy.copy_statements:
                copy_steps.append(
                    ReshapeStep(ReshapeStepRole.COPY, statement, target=staging_name)
                )

        swap_steps = []
        backup_forward = []
        backup_inverse = []
        if request.mode is not ReshapeMode.RESHAPE:
            from ....expression.statements import (
                AlterTableStatement,
                RenameTableAction,
            )

            for position, source in enumerate(request.sources):
                backup_name = (
                    request.backup_names[position]
                    if position < len(request.backup_names)
                    else f"{source.name}_backup"
                )
                backup = Table(self, backup_name, schema_name=source.schema_name)
                backup_forward.append(
                    AlterTableStatement(
                        self,
                        source,
                        RenameTableAction(self, source.name, backup_name),
                    )
                )
                backup_inverse.append(
                    AlterTableStatement(
                        self,
                        backup,
                        RenameTableAction(self, backup_name, source.name),
                    )
                )
        for staging_name, _staging, target in staging_slots:
            if request.mode is ReshapeMode.RESHAPE:
                source = request.sources[0]
                backup_name = (
                    request.backup_names[0]
                    if request.backup_names
                    else f"{source.name}_backup"
                )
                backup = Table(self, backup_name, schema_name=source.schema_name)
                swap_request = TableSwapRequest(
                    table=source,
                    staging_name=staging_name,
                    backup_name=backup_name,
                )
            else:
                # A split branch and a merged target are new names, so the
                # swap makes the staging table visible under its final name
                # without an old table to back up.
                swap_request = TableSwapRequest(
                    staging_name=staging_name,
                    final_name=target.name,
                )
            swap = self.suggest_table_swap(swap_request)
            if swap.state is not SuggestionValueState.VALUED:
                return TableReshapeSuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    mode=request.mode,
                    route=route,
                    dependents_policy=DependentsPolicy.BLOCK,
                    reason=f"the swap phase was refused: {swap.reason}",
                    alternatives=swap.alternatives
                    or (ChangePointFallback.SUPPLY_DECLARATION,),
                    property_reports=suggestion_property_reports(requested, ()),
                )
            if not swaps and (backup_forward or dependent_drops):
                # The source backups and the dependent drops ride on the first
                # swap, which the executor drives; a separate SWAP_BEFORE step
                # would be planned but never run.
                swap = replace(
                    swap,
                    steps=tuple(
                        ReshapeStep(ReshapeStepRole.SWAP_BEFORE, statement)
                        for statement in dependent_drops + backup_forward
                    )
                    + swap.steps,
                    statements=tuple(dependent_drops + backup_forward)
                    + swap.statements,
                    rollback_statements=swap.rollback_statements
                    + tuple(reversed(backup_inverse))
                    + tuple(dependent_recreates),
                )
            swaps.append(swap)
            for step in swap.steps:
                swap_steps.append(step)

        post_swap_steps = [
            ReshapeStep(ReshapeStepRole.POST_SWAP, statement)
            for statement in dependent_recreates
        ]
        steps = create_steps + copy_steps + swap_steps + post_swap_steps

        return TableReshapeSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            mode=request.mode,
            route=route,
            swaps=tuple(swaps),
            copies=tuple(copies),
            steps=tuple(steps),
            statements=tuple(step.statement for step in steps),
            rollback_statements=tuple(
                statement
                for swap in swaps
                for statement in swap.rollback_statements
            ),
            window="0",
            requires_quiesce=True,
            requires_data=True,
            dependents_policy=(
                DependentsPolicy.RECREATE
                if dependent_recreates
                else DependentsPolicy.FOLLOW
            ),
            property_reports=suggestion_property_reports(
                requested,
                tuple(
                    name
                    for name in requested
                    if name in {"route", "swap", "copy", "dependents", "identity"}
                ),
            ),
        )

    def suggest_table_swap(self, request: TableSwapRequest) -> TableSwapSuggestion:
        from ....expression.statements import (
            AlterTableStatement,
            RenameTableAction,
        )

        transactional = (
            self.supports_transactional_ddl()
            if isinstance(self, TransactionalDDLSupport)
            else True
        )
        atomic = bool(transactional)
        final_name = request.resolved_final_name
        strategy = (
            SwapStrategy.TRANSACTIONAL_RENAMES
            if atomic
            else SwapStrategy.SEQUENTIAL_WINDOW
        )
        window = "0" if atomic else "one rename"

        if request.table is None:
            # A split branch or a merged target is a new name: one rename makes
            # the staging table visible, with no old table to back up.
            staging = Table(self, request.staging_name)
            after = AlterTableStatement(
                self,
                staging,
                RenameTableAction(self, request.staging_name, final_name),
            )
            undo = AlterTableStatement(
                self,
                Table(self, final_name),
                RenameTableAction(self, final_name, request.staging_name),
            )
            return TableSwapSuggestion(
                status=SuggestionAnswerStatus.SATISFIED,
                state=SuggestionValueState.VALUED,
                strategy=strategy,
                atomic=atomic,
                window=window,
                steps=(
                    ReshapeStep(ReshapeStepRole.SWAP_AFTER, after, target=final_name),
                ),
                statements=(after,),
                rollback_statements=(undo,),
            )

        if not isinstance(request.table, Table):
            return TableSwapSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                strategy=SwapStrategy.UNSUPPORTED,
                reason="a replace swap needs an expression Table reference",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
            )

        schema = request.table.schema_name
        staging = Table(self, request.staging_name, schema_name=schema)
        backup = Table(self, request.backup_name, schema_name=schema)
        before = AlterTableStatement(
            self,
            request.table,
            RenameTableAction(self, request.table.name, request.backup_name),
        )
        after = AlterTableStatement(
            self,
            staging,
            RenameTableAction(self, request.staging_name, final_name),
        )
        undo_after = AlterTableStatement(
            self,
            Table(self, final_name, schema_name=schema),
            RenameTableAction(self, final_name, request.staging_name),
        )
        undo_before = AlterTableStatement(
            self,
            backup,
            RenameTableAction(self, request.backup_name, request.table.name),
        )
        return TableSwapSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            strategy=strategy,
            atomic=atomic,
            window=window,
            steps=(
                ReshapeStep(
                    ReshapeStepRole.SWAP_BEFORE, before, target=request.backup_name
                ),
                ReshapeStep(ReshapeStepRole.SWAP_AFTER, after, target=final_name),
            ),
            statements=(before, after),
            rollback_statements=(undo_after, undo_before),
        )

    def suggest_data_copy(self, request: DataCopyRequest) -> DataCopySuggestion:
        from ..expression.statements.ddl.partition import (
            PostgresAttachPartitionStatement,
        )

        if not isinstance(request.source, Table) or not isinstance(request.target, Table):
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                route=DataCopyRoute.UNSUPPORTED,
                reason="a data copy needs expression Table references",
                alternatives=(ChangePointFallback.SUPPLY_DECLARATION,),
            )

        identity = (
            IdentityPolicy.PRESERVE
            if request.preserve_identity
            else IdentityPolicy.RESET
        )

        if request.target_partition is not None:
            partition = request.target_partition
            if isinstance(partition, dict):
                parent = partition.get("parent")
                name = partition.get("name")
                method = partition.get("method") or partition.get("partition_type")
                bounds = partition.get("bounds") or partition.get("values")
            elif isinstance(partition, PartitionSpec):
                parent = partition.parent
                name = partition.name
                method = partition.method
                bounds = partition.bounds
            else:
                parent = name = method = bounds = None
            name = name or request.target.name
            if not parent or not bounds or str(method or "").upper() not in {
                "RANGE",
                "LIST",
                "HASH",
            }:
                return DataCopySuggestion(
                    status=SuggestionAnswerStatus.REFUSED,
                    state=SuggestionValueState.ABSENT,
                    route=DataCopyRoute.UNSUPPORTED,
                    reason=(
                        "a partition copy needs a parent table, a RANGE/LIST/HASH "
                        "method and its FOR VALUES bounds"
                    ),
                    alternatives=(
                        ChangePointFallback.SUPPLY_DECLARATION,
                        ChangePointFallback.OTHER_CLAUSE,
                    ),
                )
            attach = PostgresAttachPartitionStatement(
                self,
                partition_name=str(name),
                parent_table=str(parent),
                partition_type=str(method).upper(),
                partition_values=dict(bounds),
            )
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.SATISFIED,
                state=SuggestionValueState.VALUED,
                route=DataCopyRoute.PARTITION_ATTACH,
                identity_policy=identity,
                copy_statements=(attach,),
                requires_quiesce=not request.online,
                requires_data=True,
            )

        if not request.chunk_key:
            return DataCopySuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                route=DataCopyRoute.UNSUPPORTED,
                reason=(
                    "PostgreSQL's INSERT ... SELECT copy is batched by the "
                    "ActiveRecord layer, which needs a chunk key"
                ),
                alternatives=(ChangePointFallback.SUPPLY_FIELD,),
            )

        return DataCopySuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            route=DataCopyRoute.INSERT_SELECT,
            chunk_key=request.chunk_key,
            batch_limit=request.batch_size if request.batch_size is not None else 1000,
            order_key=request.order_key,
            source_filter=(
                request.source_filter
                if isinstance(request.source_filter, BaseExpression)
                else None
            ),
            identity_policy=identity,
            requires_quiesce=not request.online,
            requires_data=True,
        )
