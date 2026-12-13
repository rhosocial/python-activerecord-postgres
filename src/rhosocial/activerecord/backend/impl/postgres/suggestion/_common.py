# src/rhosocial/activerecord/backend/impl/postgres/suggestion/_common.py
"""Shared readers and answer constructors for PostgreSQL's partition suggestions.

One operation, one protocol, one method, one value class. The per-operation
modules in this package hold their own decision; the plan/strategy readers and
the constructors of the core value objects live here so every answer speaks the
same closed vocabulary and satisfies the same invariants.

The expression nodes are this backend's own. Core supplies only the request,
the value classes, the protocols and the property-report helper -- never a
default answer constructor.
"""

from __future__ import annotations

from typing import Any, List, Optional, Tuple

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    partition_property_reports,
)
from rhosocial.activerecord.backend.expression.column_types import ColumnBase
from rhosocial.activerecord.backend.expression.objects import Table
from ..partition.plan import PartitionSpec, PostgresPartitionPlan

__all__ = [
    "PostgresPartitionSuggestionBase",
    "_no_action",
    "_refused",
    "_unspellable",
    "_valued",
]

#: The strategies PostgreSQL can spell as a ``PARTITION BY`` clause. The closed
#: vocabulary is named by its members; a member equals the word it carries, so
#: a word read off a clause, a plan or an artifact still matches it.
_RANGE_LIST_HASH = (PartitionStrategy.RANGE, PartitionStrategy.LIST, PartitionStrategy.HASH)


def _table_name(table: Any) -> Optional[str]:
    """The table's name, whether it is a Table expression or a bare string."""
    if isinstance(table, str):
        return table
    if isinstance(table, Table):
        return table.name
    return None


def _table_schema(table: Any) -> Optional[str]:
    """The table's schema, when the table is a typed expression."""
    if isinstance(table, Table):
        return table.schema_name
    return None


def _key_name(key: Any) -> Any:
    """A partition key's column name: a string as-is, a column expression by name."""
    if isinstance(key, ColumnBase):
        return key.name
    return key


def _valued(
    request: Any,
    suggestion_class: Any,
    operations: Any,
    honoured: Any = (),
    reasons: Any = None,
) -> Any:
    """Build one operation's satisfied, valued answer."""
    return suggestion_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.VALUED,
        operations=tuple(operations),
        property_reports=partition_property_reports(request.requested, honoured, reasons),
    )


def _no_action(request: Any, suggestion_class: Any, honoured: Any = (), reasons: Any = None) -> Any:
    """Build a satisfied answer for which no statement is necessary."""
    return suggestion_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.ABSENT,
        property_reports=partition_property_reports(request.requested, honoured, reasons),
    )


def _refused(
    request: Any,
    suggestion_class: Any,
    alternatives: Any = None,
    honoured: Any = (),
    reasons: Any = None,
) -> Any:
    """Build an absent refusal whose alternatives are partition operations.

    A refusal has no ``reason`` field: the explanation belongs to the property
    reports, and the alternatives are the operations the caller can ask for
    instead. Omitting ``alternatives`` means "ask for this operation again with
    the missing or corrected input".
    """
    if alternatives is None:
        alternatives = (request.operation,)
    report_reasons = {
        name: "PostgreSQL cannot honour this property for the requested operation"
        for name in request.requested
    }
    report_reasons.update(reasons or {})
    return suggestion_class(
        status=SuggestionAnswerStatus.REFUSED,
        state=SuggestionValueState.ABSENT,
        alternatives=tuple(alternatives),
        property_reports=partition_property_reports(request.requested, honoured, report_reasons),
    )


def _unspellable(
    request: Any, suggestion_class: Any, mechanism: str, alternatives: Any
) -> Any:
    """Refuse an operation community PostgreSQL has no statement for at all."""
    return _refused(
        request,
        suggestion_class,
        alternatives=alternatives,
        honoured=(),
        reasons={item: mechanism for item in request.requested},
    )


class PostgresPartitionSuggestionBase:
    """Shared plan/strategy readers and statement builders for partition answers.

    The base adds no protocol method of its own: each operation's method lives
    in its own module and returns that operation's core value class. ``add``
    and ``sub_add`` (and ``drop`` / ``sub_drop``) share their decision with the
    sibling operation because PostgreSQL spells a nested partition as a child
    table; the child-table strategy is identical at both levels.
    """

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _suggestion_strategy(strategy: Any, plan: Any = None) -> Optional[str]:
        """The normalized RANGE/LIST/HASH word, or None when unsupported."""
        candidates: List[Any] = [strategy]
        if isinstance(plan, PostgresPartitionPlan):
            candidates.append(plan.method)
        for candidate in candidates:
            if candidate is None:
                continue
            # A PartitionStrategy member carries its word in ``value``; a
            # plain string is itself. An unsupported word (KEY, INTERVAL, ...)
            # is a definite "no mechanism", not a cue to fall back.
            if isinstance(candidate, PartitionStrategy):
                word = candidate.value
            elif isinstance(candidate, str):
                word = candidate
            else:
                continue
            # The members are compared as words: a member equals the word it
            # carries, so a bare word still lands in the closed set.
            return word if word in _RANGE_LIST_HASH else None
        return None

    @staticmethod
    def _suggestion_parent(plan: Any) -> Optional[str]:
        if isinstance(plan, (PartitionSpec, PostgresPartitionPlan)):
            return plan.parent or None
        return None

    @staticmethod
    def _suggestion_schema(plan: Any) -> Optional[str]:
        if isinstance(plan, PostgresPartitionPlan):
            return plan.schema or None
        return None

    @staticmethod
    def _suggestion_columns(plan: Any) -> Tuple[str, ...]:
        if not isinstance(plan, (PartitionSpec, PostgresPartitionPlan)):
            return ()
        columns = plan.columns
        if isinstance(columns, str):
            return (columns,)
        return tuple(columns)

    @staticmethod
    def _suggestion_spec(plan: Any) -> Any:
        """Return a concrete partition spec from a spec or a plan, else None.

        A ``PartitionSpec`` already carries ``name`` / ``parent`` / ``bounds``.
        A ``PostgresPartitionPlan`` yields its first spec through ``iter_specs``;
        a generated RANGE policy with no horizon raises there, which is the
        honest "nothing concrete to suggest" answer.
        """
        if isinstance(plan, PartitionSpec):
            return plan
        if isinstance(plan, PostgresPartitionPlan):
            try:
                for spec in plan.iter_specs():
                    return spec
            except (TypeError, ValueError):
                return None
        return None

    def _partition_clause(self, strategy: Any, keys: Any) -> Any:
        """The child-level ``PARTITION BY`` clause for one strategy and keys.

        The clause shape is the only thing a nested declaration can express:
        ``PARTITION BY <method> (<keys>)``. Anything below the clause (how many
        child partitions, their bounds) is declared by its own statements.

        Returns ``None`` when there is no clause to build: a strategy outside
        RANGE/LIST/HASH (PostgreSQL has no other nested ``PARTITION BY``) or an
        empty key list. A caller that was asked for a nested partition must then
        refuse explicitly rather than fake a clause.
        """
        word = self._suggestion_strategy(strategy, None)
        if word is None:
            return None
        columns = []
        for key in keys:
            if isinstance(key, str):
                name = key
            elif isinstance(key, ColumnBase):
                name = key.name
            else:
                return None
            if not name.strip():
                return None
            columns.append(name)
        if not columns:
            return None
        from rhosocial.activerecord.backend.expression.column_types import Column

        from ....expression.statements import (
            PartitionByHashClause,
            PartitionByListClause,
            PartitionByRangeClause,
        )

        # The dedicated clause class names the word, which is the core's way of
        # fixing a strategy on a clause node instead of trusting a bare word.
        clause_types = {
            PartitionStrategy.RANGE.value: PartitionByRangeClause,
            PartitionStrategy.LIST.value: PartitionByListClause,
            PartitionStrategy.HASH.value: PartitionByHashClause,
        }
        return clause_types[word](self, [Column(self, name) for name in columns])

    def _suggestion_child_clause(self, spec: Any) -> Any:
        """Build the child-level PARTITION BY clause of a branch, when present."""
        if not isinstance(spec, PartitionSpec):
            return None
        return self._partition_clause(spec.child_method, spec.child_columns or ())

    def _suggestion_subpartition_clause(self, request: PartitionRequest) -> Any:
        """The nested clause the request's typed ``subpartition`` declares.

        PostgreSQL has no ``SUBPARTITION BY`` word: a nested partition is a
        child partition that is itself partitioned, so the declaration lands on
        the child's own ``CREATE TABLE ... PARTITION OF`` statement as a nested
        ``PARTITION BY`` clause.

        ``None`` means the request carries no subpartition declaration. A
        declaration that exists but names no spellable strategy or key also
        yields ``None``; the caller must refuse explicitly, because silently
        dropping a declared subpartition would fake a flat answer.
        """
        sub = request.subpartition
        if sub is None:
            return None
        return self._partition_clause(sub.strategy, sub.keys or ())

    def _suggestion_drop_chain(
        self, name: str, parent: str, schema: Optional[str]
    ) -> Tuple[Any, ...]:
        """The ordered detach-then-drop statements for one leaf partition.

        ``DETACH PARTITION CONCURRENTLY`` is only part of PostgreSQL's answer on
        a server that supports it (14+); below that the single transactional
        ``DROP TABLE`` is the whole mechanism.
        """
        from ....expression.objects import Table
        from ....expression.statements import DropTableStatement
        from ..expression.statements.ddl.partition import PostgresDetachPartitionStatement

        table = Table(self, name, schema_name=schema)
        drop = DropTableStatement(self, table, if_exists=True)
        if not self.supports_detach_partition_concurrently():
            return (drop,)
        detach = PostgresDetachPartitionStatement(
            self,
            partition_name=name,
            parent_table=parent,
            schema=schema,
            parent_schema=schema,
            concurrently=True,
        )
        return (detach, drop)

    # --------------------------------------------------- shared decisions
    def _add_answer(self, request: PartitionRequest, value_class: Any, capable: bool = True) -> Any:
        """``CREATE TABLE ... PARTITION OF ... FOR VALUES`` for one child table.

        Shared by ``add`` and ``sub_add``: PostgreSQL has no separate
        subpartition DDL, so a nested partition is added by declaring one more
        child table under the partitioned child.
        """
        from ..expression.statements.ddl.partition import PostgresCreatePartitionStatement

        word = self._suggestion_strategy(request.strategy, None)
        spec = request.definitions[0] if request.definitions else None
        parent = (
            spec.parent if isinstance(spec, PartitionSpec) else None
        ) or _table_name(request.table)
        honoured = [PartitionProperty.TABLE] if parent else []
        reasons = {
            PartitionProperty.TABLE: "the plan names no parent table for the new partition.",
            PartitionProperty.DEFINITIONS: (
                "the plan yields no concrete partition definition to attach."
            ),
        }
        if spec is None or word is None:
            reason = (
                "the plan yields no concrete partition definition, so there "
                "is no partition to create."
                if spec is None
                else (
                    "PostgreSQL can create partitions only under a RANGE, LIST "
                    "or HASH parent; the requested strategy has no mechanism."
                )
            )
            return _refused(
                request,
                value_class,
                honoured=tuple(honoured),
                reasons={prop: reasons.get(prop, reason) for prop in request.requested},
            )
        name = spec.name if isinstance(spec, PartitionSpec) else None
        bounds = dict(spec.bounds) if isinstance(spec, PartitionSpec) else {}
        honoured = [PartitionProperty.TABLE] if parent else []
        if name and bounds:
            honoured.append(PartitionProperty.DEFINITIONS)
        reasons = {
            PartitionProperty.TABLE: "either the spec or the plan must name the parent table.",
            PartitionProperty.DEFINITIONS: (
                "a concrete definition needs both a name and FOR VALUES bounds."
            ),
        }
        if not name or not parent or not bounds:
            reason = (
                "the concrete partition spec carries no name."
                if not name
                else (
                    "neither the spec nor the plan names a parent table."
                    if not parent
                    else "the concrete partition spec carries no FOR VALUES bounds."
                )
            )
            return _refused(
                request,
                value_class,
                honoured=tuple(honoured),
                reasons={prop: reasons.get(prop, reason) for prop in request.requested},
            )
        clause = self._suggestion_subpartition_clause(request)
        if clause is None and request.subpartition is not None:
            sub_word = self._suggestion_strategy(request.subpartition.strategy, None)
            if sub_word is None:
                reason = (
                    "PostgreSQL forms a nested PARTITION BY only for RANGE, LIST "
                    "and HASH; the requested sub-partition strategy has no "
                    "partitioning mechanism."
                )
                alternatives = (request.operation,)
            else:
                reason = (
                    "the subpartition declaration carries no partition key "
                    "columns, so PostgreSQL cannot form the nested PARTITION BY "
                    "clause."
                )
                alternatives = (request.operation,)
            return _refused(
                request,
                value_class,
                alternatives=alternatives,
                honoured=(PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
                reasons={PartitionProperty.SUBPARTITION: reason},
            )
        if clause is None:
            clause = self._suggestion_child_clause(spec)
        if not capable:
            return _refused(
                request,
                value_class,
                honoured=(PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
                reasons={
                    PartitionProperty.DEFINITIONS: (
                        "the server reports no partition-creation support"
                    )
                },
            )
        statement = PostgresCreatePartitionStatement(
            self,
            partition_name=name,
            parent_table=parent,
            partition_type=word,
            partition_values=bounds,
            schema=_table_schema(request.table),
            parent_schema=_table_schema(request.table),
            partition_clause=clause,
        )
        return _valued(
            request,
            value_class,
            (statement,),
            honoured=(PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
        )

    def _drop_answer(self, request: PartitionRequest, value_class: Any, capable: bool = True) -> Any:
        """Detach-then-drop a leaf, or cascade-drop a subtree.

        Shared by ``drop`` and ``sub_drop``: a PostgreSQL partition is a table,
        so dropping one is child-table DDL at either level of the tree.
        """
        from ....expression.objects import Table
        from ....expression.statements import DropTableStatement

        spec = request.definitions[0] if request.definitions else None
        name = (spec.name if isinstance(spec, PartitionSpec) else None) or (
            request.names[0] if request.names else None
        )
        parent = (
            spec.parent if isinstance(spec, PartitionSpec) else None
        ) or _table_name(request.table)
        honoured = []
        if parent:
            honoured.append(PartitionProperty.TABLE)
        if name:
            honoured.append(PartitionProperty.NAMES)
        if spec is None and not name:
            reason = (
                "the plan yields no concrete partition spec, so there is no "
                "partition name to detach or drop."
            )
            return _refused(
                request,
                value_class,
                honoured=tuple(honoured),
                reasons={prop: reason for prop in request.requested},
            )
        if not name or not parent:
            reason = (
                "the concrete partition spec carries no name."
                if not name
                else "neither the spec nor the plan names a parent table."
            )
            return _refused(
                request,
                value_class,
                honoured=tuple(honoured),
                reasons={
                    PartitionProperty.TABLE: (
                        "either the spec or the plan must name the parent table."
                    ),
                    PartitionProperty.NAMES: "the concrete partition spec must carry a name.",
                },
            )
        if not capable:
            return _refused(
                request,
                value_class,
                honoured=tuple(honoured),
                reasons={PartitionProperty.NAMES: "the server reports no drop support"},
            )
        is_leaf = spec.is_leaf if isinstance(spec, PartitionSpec) else True
        if not is_leaf:
            cascade = DropTableStatement(
                self,
                Table(self, name, schema_name=_table_schema(request.table)),
                if_exists=True,
                cascade=True,
            )
            return _valued(request, value_class, (cascade,), honoured=tuple(honoured))
        return _valued(
            request,
            value_class,
            self._suggestion_drop_chain(name, parent, _table_schema(request.table)),
            honoured=tuple(honoured),
        )
