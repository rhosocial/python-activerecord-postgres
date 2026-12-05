# src/rhosocial/activerecord/backend/impl/postgres/suggestion/_common.py
"""Shared helpers for PostgreSQL's eight partition suggestion mixins.

The eight answer mixins in this package each implement one suggestion protocol.
They all read the same explicit ``PartitionRequest`` through the same readers and
assemble their answers from the same DDL expression nodes. Those helpers live
here, on :class:`PostgresPartitionSuggestionBase`, so each per-protocol module
holds only its own ``suggest_partition_<x>()`` method and the imports that method
needs. Behaviour is unchanged from the former single ``partition.py``: the
helpers still read the same strategy word, now a :class:`PartitionStrategy`
member (or the word itself), carried either by a strategy clause expression or
by the plan's own ``method``.
"""

from typing import Any, Optional, Tuple

from rhosocial.activerecord.backend.suggestion import PartitionStrategy

__all__ = ["PostgresPartitionSuggestionBase"]

#: The strategies PostgreSQL can spell as a ``PARTITION BY`` clause. The closed
#: vocabulary is named by its members; a member equals the word it carries, so
#: a word read off a clause, a plan or an artifact still matches it.
_RANGE_LIST_HASH = (PartitionStrategy.RANGE, PartitionStrategy.LIST, PartitionStrategy.HASH)


class PostgresPartitionSuggestionBase:
    """Shared plan/strategy readers and statement builders for partition answers."""

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _suggestion_strategy(strategy: Any, plan: Any) -> Optional[str]:
        """The normalized RANGE/LIST/HASH word, or None when unsupported."""
        for candidate in (strategy, getattr(plan, "method", None)):
            if candidate is None:
                continue
            # A strategy clause carries the word in ``word``/``method``. A
            # PartitionStrategy member carries it in ``value``; a plain string
            # is itself. An unsupported word (KEY, INTERVAL, ...) is a definite
            # "no mechanism", not a cue to fall back to the plan's own method.
            word = candidate
            for attr in ("word", "method", "value"):
                candidate_word = getattr(candidate, attr, None)
                if isinstance(candidate_word, str):
                    word = candidate_word
                    break
            # The members are compared as words: a member equals the word it
            # carries, so a bare word still lands in the closed set.
            return word if word in _RANGE_LIST_HASH else None
        return None

    @staticmethod
    def _suggestion_parent(plan: Any) -> Optional[str]:
        return getattr(plan, "parent", None) or None

    @staticmethod
    def _suggestion_schema(plan: Any) -> Optional[str]:
        return getattr(plan, "schema", None) or None

    @staticmethod
    def _suggestion_columns(plan: Any) -> Tuple[str, ...]:
        columns = getattr(plan, "columns", ())
        if isinstance(columns, str):
            return (columns,)
        try:
            return tuple(columns)
        except TypeError:
            return ()

    @staticmethod
    def _suggestion_spec(plan: Any) -> Any:
        """Return a concrete partition spec from a spec or a plan, else None.

        A ``PartitionSpec`` already carries ``name`` / ``parent`` / ``bounds``.
        A ``PostgresPartitionPlan`` yields its first spec through ``iter_specs``;
        a generated RANGE policy with no horizon raises there, which is the
        honest "nothing concrete to suggest" answer.
        """
        if all(hasattr(plan, attr) for attr in ("name", "parent", "bounds")):
            return plan
        iterator = getattr(plan, "iter_specs", None)
        if iterator is None:
            return None
        try:
            for spec in iterator():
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
            name = getattr(key, "name", key)
            if not isinstance(name, str) or not name.strip():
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
        return self._partition_clause(
            getattr(spec, "child_method", None),
            getattr(spec, "child_columns", None) or (),
        )

    def _suggestion_subpartition_clause(self, request: Any) -> Any:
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
        sub = getattr(request, "subpartition", None)
        if sub is None:
            return None
        return self._partition_clause(getattr(sub, "strategy", None), getattr(sub, "keys", None) or ())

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
        if not self.supports_concurrent_detach():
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
