# src/rhosocial/activerecord/backend/impl/postgres/suggestion/table_index_change_suggestion.py
"""PostgreSQL's table-index change answer.

PostgreSQL spells index creation and removal as standalone ``CREATE INDEX`` and
``DROP INDEX`` statements (``DROP INDEX`` names the index alone; no ``ON``
clause). It has **no** ``ALTER TABLE ... ADD INDEX`` / ``DROP INDEX`` action --
those exist on MySQL/MariaDB, and are not PostgreSQL grammar. The answer here is
created only from the real ``CreateIndexStatement`` / ``DropIndexStatement``
nodes; the core ``AddIndexAction`` / ``DropIndexAction`` alter-table nodes are
never used, so a request that can only be stated as an ALTER TABLE index action
is explicitly refused.
"""

from typing import Any, Dict, Optional, Tuple, Type

from rhosocial.activerecord.backend.suggestion.definitions import (
    ChangePointFallback,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableIndexChangeRequest,
    TableIndexChangeSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    change_point_reports,
)

from ._change_points import declaration_params, projection, reusable_expression

__all__ = ["PostgresTableIndexChangeSuggestionMixin"]

#: Supply the live node: a frozen projection cannot state it.
_LIVE_DECLARATION_ALTERNATIVE = (ChangePointFallback.SUPPLY_DECLARATION,)

#: Spell the statement without the qualifier this version cannot format.
_PLAIN_CLAUSE_ALTERNATIVE = (ChangePointFallback.OTHER_CLAUSE,)

#: Name the index a ``DROP INDEX`` statement has to carry.
_NAMED_INDEX_ALTERNATIVE = (ChangePointFallback.SUPPLY_FIELD,)


def _refuse(
    request: TableIndexChangeRequest,
    reason: str,
    alternatives: Tuple[ChangePointFallback, ...] = (),
    reasons: Optional[Dict[Any, str]] = None,
) -> TableIndexChangeSuggestion:
    """Explain why no chain is produced; a refusal always names a way out."""
    reason_map = {name: reason for name in request.requested}
    if reasons:
        reason_map.update(reasons)
    return TableIndexChangeSuggestion(
        SuggestionAnswerStatus.REFUSED,
        SuggestionValueState.ABSENT,
        alternatives=alternatives,
        reason=reason,
        property_reports=change_point_reports(request.requested, (), reason_map),
    )


def _satisfied(
    request: TableIndexChangeRequest, operations: Tuple[Any, ...] = ()
) -> TableIndexChangeSuggestion:
    """An answer that read every fact: either a chain or no change."""
    return TableIndexChangeSuggestion(
        SuggestionAnswerStatus.SATISFIED,
        (SuggestionValueState.VALUED if operations else SuggestionValueState.ABSENT),
        operations=operations,
        property_reports=change_point_reports(request.requested, request.requested),
    )


def _named(values: Tuple[Any, ...]) -> Optional[Dict[str, Any]]:
    """Index declared indexes by name, or None if a name is missing."""
    named: Dict[str, Any] = {}
    for value in values or ():
        params = declaration_params(value)
        name = params.get("name") if params else None
        if not isinstance(name, str) or not name:
            return None
        named[name] = value
    return named


def _live_by_name(values: Tuple[Any, ...], cls: Type[Any]) -> Dict[str, Any]:
    """Index live declaration nodes by name, skipping unusable entries."""
    named: Dict[str, Any] = {}
    for value in values or ():
        if not isinstance(value, cls):
            continue
        name = value.name
        if isinstance(name, str) and name:
            named[name] = value
    return named


class PostgresTableIndexChangeSuggestionMixin:
    """Answer an index change with standalone CREATE/DROP INDEX statements."""

    def suggest_table_index_change(
        self, request: TableIndexChangeRequest
    ) -> TableIndexChangeSuggestion:
        """Return real PostgreSQL index statements, never ALTER TABLE index actions.

        Drops come first, then creates, one statement per operation. A frozen
        declaration projection keeps plain column names, flags and the index
        method; it loses expression columns and a partial-index predicate. The
        request also carries live ``IndexDefinition`` declarations, so a change
        that needs either of those reuses the live node directly instead of
        rebuilding it from a projection that cannot state it. Options this
        dialect cannot spell still make the answer a refusal.
        """
        from rhosocial.activerecord.backend.expression.objects import Index, Table
        from rhosocial.activerecord.backend.expression.statements import (
            CreateIndexStatement,
            DropIndexStatement,
            IndexDefinition,
        )

        if not (self.supports_create_index() and self.supports_drop_index()):
            return _refuse(
                request,
                "this server version does not expose both CREATE INDEX and DROP INDEX.",
            )

        old = _named(request.old_indexes)
        new = _named(request.new_indexes)
        if old is None or new is None:
            return _refuse(
                request,
                "PostgreSQL names an index in DROP INDEX; an unnamed declaration "
                "cannot be identified without inventing a server-generated "
                "name, so name the index in its declaration.",
                _NAMED_INDEX_ALTERNATIVE,
            )

        removed = [
            name
            for name, value in old.items()
            if name not in new or projection(value) != projection(new[name])
        ]
        added = [
            name
            for name, value in new.items()
            if name not in old or projection(value) != projection(old[name])
        ]
        if not removed and not added:
            return _satisfied(request)

        old_live = _live_by_name(request.old_index_declarations, IndexDefinition)
        new_live = _live_by_name(request.new_index_declarations, IndexDefinition)
        table = Table(self, request.table_name)
        chain = []
        for name in removed:
            params = declaration_params(old_live.get(name, old[name])) or {}
            if_exists = bool(params.get("if_exists", False))
            concurrent = bool(params.get("concurrent", False))
            if if_exists and not self.supports_index_if_exists():
                return _refuse(
                    request,
                    "this server version does not spell IF EXISTS on DROP INDEX: "
                    "omit the IF EXISTS qualifier in the declaration.",
                    _PLAIN_CLAUSE_ALTERNATIVE,
                )
            if concurrent and not self.supports_streaming_btree_index_build():
                # DROP INDEX CONCURRENTLY is a PostgreSQL 18 spelling.
                return _refuse(
                    request,
                    "this server version does not spell DROP INDEX CONCURRENTLY: "
                    "omit the CONCURRENTLY qualifier in the declaration.",
                    _PLAIN_CLAUSE_ALTERNATIVE,
                )
            chain.append(
                DropIndexStatement(
                    self, Index(self, name), if_exists=if_exists, concurrent=concurrent
                )
            )

        for name in added:
            params = declaration_params(new_live.get(name, new[name]))
            if params is None:
                return _refuse(
                    request,
                    "the declaration states no parameters CREATE INDEX can "
                    "read, so no index clause is invented; pass the live "
                    "IndexDefinition in new_index_declarations.",
                    _LIVE_DECLARATION_ALTERNATIVE,
                )
            columns = params.get("columns") or ()
            if not columns or not all(
                isinstance(column, str) or reusable_expression(column) for column in columns
            ):
                return _refuse(
                    request,
                    "a frozen column projection cannot be rebuilt as a real "
                    "column or expression node for CREATE INDEX; pass the live "
                    "IndexDefinition in new_index_declarations.",
                    _LIVE_DECLARATION_ALTERNATIVE,
                )
            where = params.get("partial_condition")
            if where is not None and not reusable_expression(where):
                # A frozen predicate cannot be rebuilt as a real expression.
                return _refuse(
                    request,
                    "a frozen partial-index predicate cannot be rebuilt as a "
                    "real expression for CREATE INDEX; pass the live "
                    "IndexDefinition in new_index_declarations.",
                    _LIVE_DECLARATION_ALTERNATIVE,
                )
            include = params.get("include_columns") or None
            tablespace = params.get("tablespace")
            if_not_exists = bool(params.get("if_not_exists", False))
            concurrent = bool(params.get("concurrent", False))
            if include is not None:
                if not self.supports_index_include():
                    return _refuse(
                        request,
                        "this server version does not spell INCLUDE on CREATE INDEX: "
                        "omit INCLUDE from the declaration.",
                        _PLAIN_CLAUSE_ALTERNATIVE,
                    )
                include = list(include)
            if tablespace and not self.supports_index_tablespace():
                return _refuse(
                    request,
                    "this server version does not spell TABLESPACE on CREATE INDEX: "
                    "omit TABLESPACE from the declaration.",
                    _PLAIN_CLAUSE_ALTERNATIVE,
                )
            if if_not_exists and not self.supports_index_if_not_exists():
                return _refuse(
                    request,
                    "this server version does not spell IF NOT EXISTS on CREATE INDEX: "
                    "omit the IF NOT EXISTS qualifier in the declaration.",
                    _PLAIN_CLAUSE_ALTERNATIVE,
                )
            if concurrent and not self.supports_parallel_create_index():
                return _refuse(
                    request,
                    "this server version does not spell CREATE INDEX CONCURRENTLY: "
                    "omit the CONCURRENTLY qualifier in the declaration.",
                    _PLAIN_CLAUSE_ALTERNATIVE,
                )
            chain.append(
                CreateIndexStatement(
                    self,
                    Index(self, name),
                    table,
                    list(columns),
                    unique=bool(params.get("unique", False)),
                    if_not_exists=if_not_exists,
                    index_type=params.get("type"),
                    where=where,
                    include=include,
                    tablespace=tablespace,
                    concurrent=concurrent,
                )
            )
        return _satisfied(request, tuple(chain))
