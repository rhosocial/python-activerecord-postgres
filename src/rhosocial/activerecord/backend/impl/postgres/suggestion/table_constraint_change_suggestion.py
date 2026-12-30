# src/rhosocial/activerecord/backend/impl/postgres/suggestion/table_constraint_change_suggestion.py
"""PostgreSQL's table-constraint change answer.

``ALTER TABLE ... ADD CONSTRAINT`` and ``DROP CONSTRAINT [IF EXISTS]`` are real
PostgreSQL statements, and the core expression system already has the matching
``AddTableConstraintAction`` / ``DropTableConstraintAction`` nodes plus a
PostgreSQL formatter for the ``IF EXISTS`` qualifier (measured on PG 19beta4;
``IF EXISTS`` since 9.6). Both verbs are therefore answerable when the request
states enough to create those nodes.

A frozen projection states a constraint's *name* but not its branch class:
``PRIMARY KEY (a)`` and ``UNIQUE (a)`` freeze to the same ``("params", ...)``
value. The request also carries the live ``TableConstraint`` declarations,
whose ``branch`` names the kind; an addition reuses that node instead of
guessing. Kinds this dialect cannot spell stay refused. A drop only needs the
name and is always expressible.
"""

from typing import Any, Dict, Optional, Tuple, Type

from rhosocial.activerecord.backend.suggestion.definitions import (
    ChangePointFallback,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableConstraintChangeRequest,
    TableConstraintChangeSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    change_point_reports,
)

from ._change_points import declaration_params, projection

__all__ = ["PostgresTableConstraintChangeSuggestionMixin"]

#: Name the constraint a ``DROP CONSTRAINT`` statement has to carry.
_NAMED_CONSTRAINT_ALTERNATIVE = (ChangePointFallback.SUPPLY_FIELD,)

#: Supply the live node: a frozen projection cannot say what its branch was.
_LIVE_DECLARATION_ALTERNATIVE = (ChangePointFallback.SUPPLY_DECLARATION,)

#: Declare a kind this dialect can spell with ``ADD CONSTRAINT``.
_SPELLABLE_KIND_ALTERNATIVE = (ChangePointFallback.OTHER_CLAUSE,)


def _refuse(
    request: TableConstraintChangeRequest,
    reason: str,
    alternatives: Tuple[ChangePointFallback, ...] = (),
    reasons: Optional[Dict[Any, str]] = None,
) -> TableConstraintChangeSuggestion:
    """Explain why no chain is produced; a refusal always names a way out."""
    reason_map = {name: reason for name in request.requested}
    if reasons:
        reason_map.update(reasons)
    return TableConstraintChangeSuggestion(
        SuggestionAnswerStatus.REFUSED,
        SuggestionValueState.ABSENT,
        alternatives=alternatives,
        reason=reason,
        property_reports=change_point_reports(request.requested, (), reason_map),
    )


def _satisfied(
    request: TableConstraintChangeRequest, operations: Tuple[Any, ...] = ()
) -> TableConstraintChangeSuggestion:
    """An answer that read every fact: either a chain or no change."""
    return TableConstraintChangeSuggestion(
        SuggestionAnswerStatus.SATISFIED,
        (SuggestionValueState.VALUED if operations else SuggestionValueState.ABSENT),
        operations=operations,
        property_reports=change_point_reports(request.requested, request.requested),
    )


def _named(values: Tuple[Any, ...]) -> Optional[Dict[str, Any]]:
    """Index declared constraints by name, or None if a name is missing.

    PostgreSQL's ``DROP CONSTRAINT`` names a constraint; it has no "drop the
    constraint on these columns" form, so an unnamed declaration cannot be
    expressed without inventing a server-generated name.
    """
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


def _spellable_constraint(dialect: Any, constraint: Any) -> bool:
    """Whether ``ADD CONSTRAINT`` can actually spell this live node.

    The accept surface is measured on PostgreSQL 19beta4: PRIMARY KEY, UNIQUE,
    CHECK, FOREIGN KEY and EXCLUDE can all be added. EXCLUDE is gated by its own
    probe; an unknown branch, or a trait the grammar puts on a narrower set of
    kinds, is not spelled by inventing a constraint the declaration did not
    state.
    """
    from rhosocial.activerecord.backend.expression.statements import (
        ConstraintValidation,
        TableCheckConstraint,
        TableExcludeConstraint,
        TableForeignKeyConstraint,
        TablePrimaryKeyConstraint,
        TableUniqueConstraint,
    )

    branch = constraint.branch
    try:
        if isinstance(branch, TableExcludeConstraint):
            if not dialect.supports_exclude_constraint():
                return False
            _formatter = dialect.format_table_exclude_constraint
        elif isinstance(branch, TablePrimaryKeyConstraint):
            _formatter = dialect.format_table_primary_key_constraint
        elif isinstance(branch, TableUniqueConstraint):
            _formatter = dialect.format_table_unique_constraint
        elif isinstance(branch, TableCheckConstraint):
            _formatter = dialect.format_table_check_constraint
        elif isinstance(branch, TableForeignKeyConstraint):
            _formatter = dialect.format_table_foreign_key_constraint
        else:
            return False
    except AttributeError:
        return False
    if constraint.validation is ConstraintValidation.NOVALIDATE:
        if not isinstance(branch, (TableCheckConstraint, TableForeignKeyConstraint)):
            return False
        if not dialect.supports_constraint_novalidate():
            return False
    return True


class PostgresTableConstraintChangeSuggestionMixin:
    """Answer a constraint change with real ALTER TABLE constraint actions."""

    def suggest_table_constraint_change(
        self, request: TableConstraintChangeRequest
    ) -> TableConstraintChangeSuggestion:
        """Drop removed constraints, then add live replacement constraint nodes.

        Each action gets its own ``AlterTableStatement``: one action per
        statement, as the core planner does. Drops use ``IF EXISTS`` on every
        version this backend supports. Additions take the live ``TableConstraint``
        from ``new_constraint_declarations`` (keyed by name), falling back to a
        live node passed directly in ``new_constraints``. A frozen projection
        cannot say whether its branch was PRIMARY KEY or UNIQUE, and a branch
        this dialect cannot spell is not invented: both are refused.
        """
        from rhosocial.activerecord.backend.expression.objects import Table
        from rhosocial.activerecord.backend.expression.statements import (
            AddTableConstraintAction,
            AlterTableStatement,
            DropTableConstraintAction,
            TableConstraint,
        )

        if not (self.supports_add_constraint() and self.supports_drop_constraint()):
            return _refuse(
                request,
                "this server version does not expose both ALTER TABLE ADD "
                "CONSTRAINT and DROP CONSTRAINT.",
            )

        old = _named(request.old_constraints)
        new = _named(request.new_constraints)
        if old is None or new is None:
            return _refuse(
                request,
                "PostgreSQL names a constraint in DROP CONSTRAINT; an unnamed "
                "declaration cannot be identified without inventing a "
                "server-generated name, so name the constraint in its "
                "declaration.",
                _NAMED_CONSTRAINT_ALTERNATIVE,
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

        new_live = _live_by_name(request.new_constraint_declarations, TableConstraint)
        replacements = {}
        for name in added:
            constraint = new_live.get(name)
            if constraint is None and isinstance(new[name], TableConstraint):
                constraint = new[name]
            if constraint is None:
                return _refuse(
                    request,
                    "a frozen constraint projection cannot say whether its "
                    "branch was PRIMARY KEY or UNIQUE, so no constraint kind "
                    "is invented; pass the live TableConstraint in "
                    "new_constraint_declarations.",
                    _LIVE_DECLARATION_ALTERNATIVE,
                )
            if not _spellable_constraint(self, constraint):
                return _refuse(
                    request,
                    "the declared constraint kind, or a trait PostgreSQL allows "
                    "on it, cannot be spelled by ALTER TABLE ADD CONSTRAINT; "
                    "declare a constraint kind PostgreSQL can add: PRIMARY "
                    "KEY, UNIQUE, CHECK, FOREIGN KEY, or a supported EXCLUDE.",
                    _SPELLABLE_KIND_ALTERNATIVE,
                )
            replacements[name] = constraint

        table = Table(self, request.table_name)
        chain = []
        if_exists = self.supports_drop_constraint_if_exists()
        for name in removed:
            action = DropTableConstraintAction(self, name, if_exists=if_exists)
            chain.append(AlterTableStatement(self, table, action))
        for name in added:
            action = AddTableConstraintAction(self, replacements[name])
            chain.append(AlterTableStatement(self, table, action))
        return _satisfied(request, tuple(chain))
