# src/rhosocial/activerecord/backend/impl/postgres/functions/pg_hint_plan.py
"""
pg_hint_plan hint creators.

Creators return plain dictionary payloads (``HintPayload``), not expression
nodes: a hint is a comment carried by a statement, so the phrase is formatted by
the dialect formatter and never assembled here. Every payload carries every key
(``None``/``()`` where a field does not apply), which is what makes it
self-describing on the artifact wire.
"""

from typing import TYPE_CHECKING, Sequence, Union

from rhosocial.activerecord.backend.impl.postgres.expression.query_parts import (
    CorrectionKind,
    HintGroup,
    HintPayload,
    HintKind,
    HintTarget,
    hint_target,
    make_hint_payload,
)
from rhosocial.activerecord.backend.impl.postgres.expression.statements import (
    PostgresLoadLibraryExpression,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


def _targets(targets: Sequence[HintTarget]) -> tuple:
    """Resolve every relation target to the spelling on the wire."""
    return tuple(hint_target(target) for target in targets)


def _leading_item(target: Union[HintTarget, HintGroup, Sequence[HintTarget]]) -> Union[str, tuple]:
    """One ``Leading`` argument: a target or a nested pair of targets."""
    if isinstance(target, HintGroup):
        return tuple(target.tables)
    if isinstance(target, (list, tuple)):
        return _targets(target)
    return hint_target(target)


def hint_seq_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``SeqScan(table)``."""
    return make_hint_payload(HintKind.SEQ_SCAN, tables=(hint_target(table),))


def hint_tid_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``TidScan(table)``."""
    return make_hint_payload(HintKind.TID_SCAN, tables=(hint_target(table),))


def hint_index_scan(dialect: "SQLDialectBase", table: HintTarget, *indexes: str) -> "HintPayload":
    """``IndexScan(table [index ...])``."""
    return make_hint_payload(HintKind.INDEX_SCAN, tables=(hint_target(table),), indexes=indexes)


def hint_index_only_scan(
    dialect: "SQLDialectBase", table: HintTarget, *indexes: str
) -> "HintPayload":
    """``IndexOnlyScan(table [index ...])``."""
    return make_hint_payload(
        HintKind.INDEX_ONLY_SCAN, tables=(hint_target(table),), indexes=indexes
    )


def hint_bitmap_scan(dialect: "SQLDialectBase", table: HintTarget, *indexes: str) -> "HintPayload":
    """``BitmapScan(table [index ...])``."""
    return make_hint_payload(HintKind.BITMAP_SCAN, tables=(hint_target(table),), indexes=indexes)


def hint_index_scan_regexp(
    dialect: "SQLDialectBase", table: HintTarget, *regexps: str
) -> "HintPayload":
    """``IndexScanRegexp(table [POSIX Regexp ...])``."""
    return make_hint_payload(
        HintKind.INDEX_SCAN_REGEXP, tables=(hint_target(table),), indexes=regexps
    )


def hint_index_only_scan_regexp(
    dialect: "SQLDialectBase", table: HintTarget, *regexps: str
) -> "HintPayload":
    """``IndexOnlyScanRegexp(table [POSIX Regexp ...])``."""
    return make_hint_payload(
        HintKind.INDEX_ONLY_SCAN_REGEXP, tables=(hint_target(table),), indexes=regexps
    )


def hint_bitmap_scan_regexp(
    dialect: "SQLDialectBase", table: HintTarget, *regexps: str
) -> "HintPayload":
    """``BitmapScanRegexp(table [POSIX Regexp ...])``."""
    return make_hint_payload(
        HintKind.BITMAP_SCAN_REGEXP, tables=(hint_target(table),), indexes=regexps
    )


def hint_no_seq_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``NoSeqScan(table)``."""
    return make_hint_payload(HintKind.NO_SEQ_SCAN, tables=(hint_target(table),))


def hint_no_tid_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``NoTidScan(table)``."""
    return make_hint_payload(HintKind.NO_TID_SCAN, tables=(hint_target(table),))


def hint_no_index_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``NoIndexScan(table)``."""
    return make_hint_payload(HintKind.NO_INDEX_SCAN, tables=(hint_target(table),))


def hint_no_index_only_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``NoIndexOnlyScan(table)``."""
    return make_hint_payload(HintKind.NO_INDEX_ONLY_SCAN, tables=(hint_target(table),))


def hint_no_bitmap_scan(dialect: "SQLDialectBase", table: HintTarget) -> "HintPayload":
    """``NoBitmapScan(table)``."""
    return make_hint_payload(HintKind.NO_BITMAP_SCAN, tables=(hint_target(table),))


def hint_disable_index(
    dialect: "SQLDialectBase", table: HintTarget, *indexes: str
) -> "HintPayload":
    """``DisableIndex(table index ...)`` (pg_hint_plan 1.8+)."""
    return make_hint_payload(HintKind.DISABLE_INDEX, tables=(hint_target(table),), indexes=indexes)


def hint_hash_join(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``HashJoin(table table ...)``."""
    return make_hint_payload(HintKind.HASH_JOIN, tables=_targets(tables))


def hint_merge_join(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``MergeJoin(table table ...)``."""
    return make_hint_payload(HintKind.MERGE_JOIN, tables=_targets(tables))


def hint_nest_loop(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``NestLoop(table table ...)``."""
    return make_hint_payload(HintKind.NEST_LOOP, tables=_targets(tables))


def hint_no_hash_join(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``NoHashJoin(table table ...)``."""
    return make_hint_payload(HintKind.NO_HASH_JOIN, tables=_targets(tables))


def hint_no_merge_join(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``NoMergeJoin(table table ...)``."""
    return make_hint_payload(HintKind.NO_MERGE_JOIN, tables=_targets(tables))


def hint_no_nest_loop(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``NoNestLoop(table table ...)``."""
    return make_hint_payload(HintKind.NO_NEST_LOOP, tables=_targets(tables))


def hint_memoize(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``Memoize(table table ...)`` (PostgreSQL 17+, pg_hint_plan 1.4+).

    pg_hint_plan requires at least two relations for this hint.
    """
    return make_hint_payload(HintKind.MEMOIZE, tables=_targets(tables))


def hint_no_memoize(dialect: "SQLDialectBase", *tables: HintTarget) -> "HintPayload":
    """``NoMemoize(table table ...)`` (PostgreSQL 17+, pg_hint_plan 1.4+).

    pg_hint_plan requires at least two relations for this hint.
    """
    return make_hint_payload(HintKind.NO_MEMOIZE, tables=_targets(tables))


def hint_leading(
    dialect: "SQLDialectBase",
    *targets: Union[HintTarget, HintGroup, Sequence[HintTarget]],
) -> "HintPayload":
    """``Leading(...)``; pass :class:`HintGroup` (or a tuple) for nested pairs."""
    return make_hint_payload(
        HintKind.LEADING, sequence=tuple(_leading_item(target) for target in targets)
    )


def hint_rows(
    dialect: "SQLDialectBase",
    kind: CorrectionKind,
    amount: float,
    *tables: HintTarget,
) -> "HintPayload":
    """``Rows(table table ... correction)`` with a typed correction operator."""
    return make_hint_payload(
        HintKind.ROWS,
        tables=_targets(tables),
        correction_kind=kind,
        correction_amount=amount,
    )


def hint_parallel(
    dialect: "SQLDialectBase", table: HintTarget, workers: int, soft: bool = True
) -> "HintPayload":
    """``Parallel(table workers [soft|hard])``."""
    return make_hint_payload(
        HintKind.PARALLEL,
        tables=(hint_target(table),),
        workers=workers,
        soft=soft,
    )


def hint_set(dialect: "SQLDialectBase", guc: str, value: object) -> "HintPayload":
    """``Set(GUC-param value)`` for planner-time GUC overrides."""
    return make_hint_payload(HintKind.SET, guc=guc, guc_value=value)


def load_pg_hint_plan(dialect: "SQLDialectBase") -> PostgresLoadLibraryExpression:
    """Create ``LOAD 'pg_hint_plan'`` for the current session.

    ``CREATE EXTENSION pg_hint_plan`` alone does not install the planner hook;
    the library must be loaded per session (or listed in
    ``shared_preload_libraries`` on the server).
    """
    return PostgresLoadLibraryExpression(dialect, "pg_hint_plan")


__all__ = [
    "CorrectionKind",
    "hint_seq_scan",
    "hint_tid_scan",
    "hint_index_scan",
    "hint_index_only_scan",
    "hint_bitmap_scan",
    "hint_index_scan_regexp",
    "hint_index_only_scan_regexp",
    "hint_bitmap_scan_regexp",
    "hint_no_seq_scan",
    "hint_no_tid_scan",
    "hint_no_index_scan",
    "hint_no_index_only_scan",
    "hint_no_bitmap_scan",
    "hint_disable_index",
    "hint_hash_join",
    "hint_merge_join",
    "hint_nest_loop",
    "hint_no_hash_join",
    "hint_no_merge_join",
    "hint_no_nest_loop",
    "hint_memoize",
    "hint_no_memoize",
    "hint_leading",
    "hint_rows",
    "hint_parallel",
    "hint_set",
    "load_pg_hint_plan",
]
