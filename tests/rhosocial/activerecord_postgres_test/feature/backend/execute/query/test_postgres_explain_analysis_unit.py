# tests/rhosocial/activerecord_postgres_test/feature/backend/execute/query/test_postgres_explain_analysis_unit.py
"""Pure unit tests for PostgreSQL EXPLAIN plan classification.

No database and no network: every plan below is a fixture.  The TEXT fixtures
are verbatim rows from the PostgreSQL documentation's EXPLAIN examples; the
JSON fixtures are handwritten documents shaped like the server's
``EXPLAIN (FORMAT JSON)`` answer.

What these tests pin:

* only genuine plan-node lines produce a verdict, so a filter literal or a
  column that spells ``index scan`` cannot be mistaken for a node;
* the verdict is aggregated per plan from every relation access, with the
  documented precedence;
* a covering verdict is contradicted by a ``Heap Fetches`` counter above zero;
* the JSON document is parsed into the typed plan model rather than crashing
  on a non-string cell, and both sync and async backends share that path.
"""

from typing import Any, Dict, List

import pytest

from rhosocial.activerecord.backend.explain.usage import IndexUsage
from rhosocial.activerecord.backend.impl.postgres.backend.async_backend import (
    AsyncPostgresBackend,
)
from rhosocial.activerecord.backend.impl.postgres.backend.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.backend.base import PostgresBackendMixin
from rhosocial.activerecord.backend.impl.postgres.explain import (
    IndexUsage as BackendIndexUsage,
)
from rhosocial.activerecord.backend.impl.postgres.explain import (
    PostgresExplainPlanLine,
    PostgresExplainPlanNode,
    PostgresExplainResult,
    PostgresPlanAccessSummary,
    PostgresPlanNodeCatalogue,
    PostgresPlanNodeKind,
)

# ---------------------------------------------------------------------------
# TEXT fixtures (PostgreSQL documentation, chapter 14 "Using EXPLAIN")
# ---------------------------------------------------------------------------

SEQ_SCAN = [
    "                         QUERY PLAN",
    "-------------------------------------------------------------",
    " Seq Scan on tenk1  (cost=0.00..458.00 rows=10000 width=244)",
]

INDEX_SCAN = [
    "                                     QUERY PLAN",
    "------------------------------------------------------------------------------------",
    " Index Scan using tenk1_unique1 on tenk1  (cost=0.00..148.03 rows=100 width=244)",
    "   Index Cond: (unique1 < 100)",
]

INDEX_ONLY_SCAN_CLEAN = [
    "                                        QUERY PLAN",
    "------------------------------------------------------------------------------------------",
    " Index Only Scan using tenk1_pkey on tenk1  (cost=0.29..335.29 rows=10000 width=4)",
    "   Heap Fetches: 0",
]

INDEX_ONLY_SCAN_STALE_VISIBILITY_MAP = [
    " Index Only Scan using tenk1_pkey on tenk1  (cost=0.29..335.29 rows=10000 width=4)",
    "   Heap Fetches: 999",
]

SEQ_SCAN_JOIN_INDEX_ONLY = [
    " Nested Loop  (cost=0.29..13.30 rows=1 width=244)",
    "   ->  Seq Scan on a  (cost=0.00..458.00 rows=10000 width=244)",
    "   ->  Index Only Scan using b_covering on b  (cost=0.29..1.01 rows=1 width=0)",
    "         Heap Fetches: 0",
]

BITMAP_PAIR = [
    "                                  QUERY PLAN",
    "------------------------------------------------------------------------------",
    " Bitmap Heap Scan on tenk1  (cost=5.07..229.20 rows=101 width=244)",
    "   Recheck Cond: (unique1 < 100)",
    "   ->  Bitmap Index Scan on tenk1_unique1  (cost=0.00..5.04 rows=101 width=0)",
    "         Index Cond: (unique1 < 100)",
]

FILTER_LITERAL_SPELLING_INDEX_SCAN = [
    " Seq Scan on notes  (cost=0.00..20.00 rows=1 width=32)",
    "   Filter: (note = 'index scan'::text)",
]

IDENTIFIER_SPELLING_INDEX_ONLY_SCAN = [
    " Seq Scan on notes  (cost=0.00..20.00 rows=1 width=32)",
    "   Output: index_only_scan",
    "   Filter: (index_only_scan = 'index only scan'::text)",
]

FILTER_LITERAL_WITHOUT_ANY_NODE = [
    "   Filter: (note = 'index only scan'::text)",
    "   Heap Fetches: 0",
]


def _text_result(lines: List[str], heap_fetches: Any = None) -> PostgresExplainResult:
    """A result built the way the backend builds it, from raw TEXT rows."""
    raw_rows: List[Dict[str, Any]] = [{"QUERY PLAN": line} for line in lines]
    if heap_fetches is not None:
        return PostgresExplainResult(
            raw_rows=raw_rows,
            sql="EXPLAIN SELECT ...",
            duration=0.0,
            rows=[PostgresExplainPlanLine(line=line) for line in lines],
            heap_fetches=heap_fetches,
        )
    return PostgresExplainResult.from_raw_rows(
        raw_rows=raw_rows, sql="EXPLAIN SELECT ...", duration=0.0
    )


# ---------------------------------------------------------------------------
# Node-line classification
# ---------------------------------------------------------------------------


class TestNodeLineClassification:
    @pytest.mark.parametrize(
        "line,expected",
        [
            (" Seq Scan on tenk1  (cost=0.00..458.00 rows=10000 width=244)", "Seq Scan"),
            (
                "   ->  Index Scan Backward using i on t  (cost=0.00..1.00 rows=1 width=4)",
                "Index Scan Backward",
            ),
            (
                "   ->  Index Only Scan using i on t  (cost=0.00..1.00 rows=1 width=0)",
                "Index Only Scan",
            ),
            (
                "   ->  Bitmap Index Scan on i  (cost=0.00..1.00 rows=1 width=0)",
                "Bitmap Index Scan",
            ),
            (" Hash Join  (cost=1.00..2.00 rows=1 width=4)", "Hash Join"),
            (" Hash  (cost=1.00..2.00 rows=1 width=4)", "Hash"),
            (" BitmapAnd  (cost=1.00..2.00 rows=1 width=4)", "BitmapAnd"),
            (" CTE Scan on cte  (cost=0.00..1.00 rows=1 width=4)", "CTE Scan"),
        ],
    )
    def test_node_labels_are_recognised(self, line, expected):
        assert PostgresExplainPlanLine(line=line).node_label() == expected

    @pytest.mark.parametrize(
        "line",
        [
            "   Filter: (note = 'index scan'::text)",
            "   Index Cond: (unique1 < 100)",
            "   Recheck Cond: (unique1 < 100)",
            "   Rows Removed by Filter: 4",
            "   Heap Fetches: 999",
            "   Sort Key: created_at",
            "   Group Key: tenant_id",
            "   Buffers: shared hit=12",
            "   Planning Time: 0.123 ms",
            "   Execution Time: 1.456 ms",
            "   Output: index_only_scan",
            "   Presorted Key: created_at",
            "   Workers Planned: 2",
            "   Workers Launched: 2",
            "   Actual Rows: 1",
            "   Hash Cond: (a.id = b.id)",
            "   Merge Cond: (a.id = b.id)",
            "   QUERY PLAN",
            "-------------------------------------------------------------------",
        ],
    )
    def test_attribute_and_header_lines_are_not_nodes(self, line):
        assert PostgresExplainPlanLine(line=line).node_label() is None

    def test_a_word_that_only_starts_like_a_label_is_not_a_node(self):
        assert PostgresExplainPlanLine(line=" Seq Scanned tenk1").node_label() is None
        assert PostgresExplainPlanLine(line="index_only_scan = 1").node_label() is None

    def test_every_access_kind_is_reachable_from_the_catalogue(self):
        kinds = set(PostgresPlanNodeCatalogue.NODE_KINDS.values())
        assert kinds == set(PostgresPlanNodeKind)
        assert PostgresPlanNodeCatalogue.access_kind("Seq Scan") is PostgresPlanNodeKind.TABLE_SCAN
        assert (
            PostgresPlanNodeCatalogue.access_kind("Index Scan") is PostgresPlanNodeKind.INDEX_LOOKUP
        )
        assert (
            PostgresPlanNodeCatalogue.access_kind("Bitmap Heap Scan")
            is PostgresPlanNodeKind.BITMAP_HEAP_SCAN
        )
        assert (
            PostgresPlanNodeCatalogue.access_kind("Bitmap Index Scan")
            is PostgresPlanNodeKind.BITMAP_INDEX_SCAN
        )
        assert (
            PostgresPlanNodeCatalogue.access_kind("Index Only Scan")
            is PostgresPlanNodeKind.COVERING
        )
        assert (
            PostgresPlanNodeCatalogue.access_kind("Foreign Scan")
            is PostgresPlanNodeKind.RELATION_UNCLASSIFIED
        )
        assert (
            PostgresPlanNodeCatalogue.access_kind("An Unknown Future Node")
            is PostgresPlanNodeKind.STRUCTURAL
        )


# ---------------------------------------------------------------------------
# TEXT verdicts
# ---------------------------------------------------------------------------


class TestTextVerdicts:
    def test_plain_seq_scan_is_a_full_scan(self):
        result = _text_result(SEQ_SCAN)
        assert result.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert result.is_full_scan is True
        assert result.is_index_used is False
        assert result.is_covering_index is False
        assert result.heap_fetches is None

    def test_index_scan_is_a_lookup(self):
        result = _text_result(INDEX_SCAN)
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP
        assert result.is_index_used is True
        assert result.is_covering_index is False
        assert result.heap_fetches is None

    def test_index_only_scan_with_zero_heap_fetches_is_covering(self):
        result = _text_result(INDEX_ONLY_SCAN_CLEAN)
        assert result.analyze_index_usage() is IndexUsage.COVERING_INDEX
        assert result.is_covering_index is True
        assert result.heap_fetches == 0

    def test_index_only_scan_with_heap_fetches_is_not_covering(self):
        result = _text_result(INDEX_ONLY_SCAN_STALE_VISIBILITY_MAP)
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP
        assert result.is_covering_index is False
        assert result.heap_fetches == 999

    def test_seq_scan_beside_an_index_only_scan_is_still_a_full_scan(self):
        result = _text_result(SEQ_SCAN_JOIN_INDEX_ONLY)
        assert result.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert result.is_full_scan is True
        assert result.is_covering_index is False
        assert result.heap_fetches == 0

    def test_bitmap_pair_is_one_lookup(self):
        result = _text_result(BITMAP_PAIR)
        summary = result.access_summary()
        assert summary.index_lookups == 1
        assert summary.covering_scans == 0
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_filter_literal_does_not_make_a_seq_scan_a_lookup(self):
        result = _text_result(FILTER_LITERAL_SPELLING_INDEX_SCAN)
        assert result.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert result.is_index_used is False

    def test_identifier_and_literal_do_not_make_a_seq_scan_covering(self):
        result = _text_result(IDENTIFIER_SPELLING_INDEX_ONLY_SCAN)
        assert result.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert result.is_covering_index is False

    def test_no_node_rows_mean_no_verdict(self):
        assert _text_result([]).analyze_index_usage() is IndexUsage.UNKNOWN
        assert (
            _text_result(FILTER_LITERAL_WITHOUT_ANY_NODE).analyze_index_usage()
            is IndexUsage.UNKNOWN
        )

    def test_empty_result_has_no_heap_fetches(self):
        result = _text_result([])
        assert result.heap_fetches is None
        assert result.is_full_scan is False
        assert result.is_index_used is False
        assert result.is_covering_index is False

    def test_heap_fetches_are_summed_across_index_only_scans(self):
        lines = [
            " Nested Loop  (cost=0.29..20.00 rows=2 width=8)",
            "   ->  Index Only Scan using i on a  (cost=0.29..8.30 rows=1 width=4)",
            "         Heap Fetches: 3",
            "   ->  Index Only Scan using j on b  (cost=0.29..8.30 rows=1 width=4)",
            "         Heap Fetches: 4",
        ]
        result = _text_result(lines)
        assert result.heap_fetches == 7
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_a_wrapper_scan_leaves_the_child_access_in_charge(self):
        lines = [
            " CTE Scan on recent_orders  (cost=0.00..20.00 rows=10 width=8)",
            "   CTE recent_orders",
            "     ->  Index Only Scan using i on orders  (cost=0.29..8.30 rows=1 width=4)",
            "           Heap Fetches: 0",
        ]
        result = _text_result(lines)
        assert result.analyze_index_usage() is IndexUsage.COVERING_INDEX

    def test_a_standalone_bitmap_index_scan_is_a_lookup(self):
        lines = [" Bitmap Index Scan on i  (cost=0.00..5.04 rows=101 width=0)"]
        assert _text_result(lines).analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_a_bitmap_heap_scan_without_an_index_child_is_still_a_lookup(self):
        # The bitmap may come from a BitmapAnd/BitmapOr the display omitted;
        # a heap scan exists only because an index built a bitmap.
        lines = [
            " Bitmap Heap Scan on t  (cost=4.20..13.67 rows=6 width=244)",
            "   Recheck Cond: (x < 100)",
        ]
        assert _text_result(lines).analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_a_plan_without_a_relation_access_has_no_verdict(self):
        lines = [" Result  (cost=0.00..0.01 rows=1 width=0)"]
        assert _text_result(lines).access_summary().table_scans == 0
        assert _text_result(lines).analyze_index_usage() is IndexUsage.UNKNOWN

    def test_an_unclassifiable_relation_access_blocks_a_covering_claim(self):
        lines = [
            " Nested Loop  (cost=0.29..20.00 rows=1 width=8)",
            "   ->  Index Only Scan using i on a  (cost=0.29..8.30 rows=1 width=4)",
            "         Heap Fetches: 0",
            "   ->  Foreign Scan on remote  (cost=10.00..20.00 rows=1 width=4)",
        ]
        assert _text_result(lines).analyze_index_usage() is IndexUsage.UNKNOWN

    def test_keyword_spelling_detail_lines_do_not_change_a_seq_scan(self):
        # Plain Seq Scan stays a full scan when other detail lines spell the
        # keywords that used to decide the verdict.
        lines = [
            " Seq Scan on notes  (cost=0.00..20.00 rows=1 width=32)",
            "   Output: index_only_scan",
            "   Filter: ((note = 'index scan'::text) OR (note = 'index only scan'::text))",
        ]
        result = _text_result(lines)
        assert result.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert result.access_summary().table_scans == 1


# ---------------------------------------------------------------------------
# The shared vocabulary
# ---------------------------------------------------------------------------


class TestSharedVocabulary:
    def test_the_backend_reexports_the_core_enum(self):
        assert BackendIndexUsage is IndexUsage

    def test_analysis_returns_enum_members(self):
        assert isinstance(_text_result(SEQ_SCAN).analyze_index_usage(), IndexUsage)
        assert _text_result(SEQ_SCAN).analyze_index_usage() is IndexUsage.FULL_SCAN

    def test_the_properties_delegate_to_the_enum(self):
        cases = [
            (SEQ_SCAN, IndexUsage.FULL_SCAN),
            (INDEX_SCAN, IndexUsage.INDEX_WITH_LOOKUP),
            (INDEX_ONLY_SCAN_CLEAN, IndexUsage.COVERING_INDEX),
            (FILTER_LITERAL_WITHOUT_ANY_NODE, IndexUsage.UNKNOWN),
        ]
        for lines, usage in cases:
            result = _text_result(lines)
            assert result.is_full_scan is usage.is_full_scan
            assert result.is_index_used is usage.is_index_used
            assert result.is_covering_index is usage.is_covering_index


# ---------------------------------------------------------------------------
# JSON (structured) plans
# ---------------------------------------------------------------------------


def _json_document(plan: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [{"QUERY PLAN": [{"Plan": plan}]}]


def _json_result(plan: Dict[str, Any]) -> PostgresExplainResult:
    return PostgresExplainResult.from_raw_rows(
        raw_rows=_json_document(plan), sql="EXPLAIN (FORMAT JSON) SELECT ...", duration=0.0
    )


JSON_COVERING = {
    "Node Type": "Index Only Scan",
    "Index Name": "orders_covering",
    "Relation Name": "orders",
    "Alias": "orders",
    "Heap Fetches": 0,
    "Total Cost": 8.30,
    "Plans": [],
}

JSON_MIXED_BITMAP = {
    "Node Type": "Bitmap Heap Scan",
    "Relation Name": "orders",
    "Heap Blocks": 4,
    "Plans": [
        {
            "Node Type": "Bitmap Index Scan",
            "Index Name": "orders_status",
            "Plans": [],
        }
    ],
}

JSON_JOIN = {
    "Node Type": "Nested Loop",
    "Plans": [
        {"Node Type": "Seq Scan", "Relation Name": "a", "Plans": []},
        {
            "Node Type": "Index Only Scan",
            "Index Name": "b_covering",
            "Relation Name": "b",
            "Heap Fetches": 0,
            "Plans": [],
        },
    ],
}


class TestJsonPlans:
    def test_a_json_cell_is_parsed_instead_of_raising(self):
        result = _json_result(JSON_COVERING)
        assert result.plan is not None
        assert result.plan.node_type == "Index Only Scan"
        assert result.plan.index_name == "orders_covering"
        assert result.plan.relation_name == "orders"
        assert result.plan.heap_fetches == 0
        # No text lines were invented for a structured plan.
        assert result.rows == []

    def test_extra_node_keys_are_kept_out_of_the_logic(self):
        result = _json_result(JSON_COVERING)
        # ``Total Cost`` is retained as an extra and never changes the verdict.
        assert result.plan.model_extra["Total Cost"] == 8.30
        assert result.analyze_index_usage() is IndexUsage.COVERING_INDEX
        assert result.heap_fetches == 0

    def test_covering_json_plan(self):
        result = _json_result(JSON_COVERING)
        assert result.analyze_index_usage() is IndexUsage.COVERING_INDEX
        assert result.is_covering_index is True

    def test_json_without_analyze_counters_leaves_heap_fetches_unproven(self):
        plan = {"Node Type": "Index Only Scan", "Relation Name": "t", "Plans": []}
        result = _json_result(plan)
        assert result.analyze_index_usage() is IndexUsage.COVERING_INDEX
        assert result.heap_fetches is None

    def test_a_json_document_without_a_plan_key_is_refused(self):
        raw_rows = [{"QUERY PLAN": "not a plan document"}]
        legacy = PostgresExplainResult.from_raw_rows(raw_rows=raw_rows, sql="EXPLAIN", duration=0.0)
        assert legacy.plan is None
        assert legacy.rows[0].line == "not a plan document"

    def test_a_json_cell_shaped_as_text_is_parsed(self):
        raw_rows = [
            {"QUERY PLAN": '[{"Plan": {"Node Type": "Index Only Scan", "Heap Fetches": 0}}]'}
        ]
        parsed = PostgresExplainResult.from_raw_rows(raw_rows=raw_rows, sql="EXPLAIN", duration=0.0)
        assert parsed.plan is not None
        assert parsed.analyze_index_usage() is IndexUsage.COVERING_INDEX

    def test_a_bitmap_heap_scan_absorbs_its_bitmap_index_scan(self):
        result = _json_result(JSON_MIXED_BITMAP)
        summary = result.access_summary()
        assert summary.index_lookups == 1
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_a_bitmap_pair_beneath_bitmap_and_is_still_one_lookup(self):
        plan = {
            "Node Type": "Bitmap Heap Scan",
            "Relation Name": "t",
            "Plans": [
                {
                    "Node Type": "BitmapAnd",
                    "Plans": [
                        {"Node Type": "Bitmap Index Scan", "Index Name": "i1", "Plans": []},
                        {"Node Type": "Bitmap Index Scan", "Index Name": "i2", "Plans": []},
                    ],
                }
            ],
        }
        summary = _json_result(plan).access_summary()
        assert summary.index_lookups == 1

    def test_join_promotes_a_full_scan_over_a_covering_side(self):
        result = _json_result(JSON_JOIN)
        assert result.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert result.access_summary().covering_scans == 1

    def test_multi_node_aggregation_sums_heap_fetches_and_demotes_coverage(self):
        plan = {
            "Node Type": "Nested Loop",
            "Plans": [
                {
                    "Node Type": "Index Only Scan",
                    "Index Name": "a_covering",
                    "Heap Fetches": 0,
                    "Plans": [],
                },
                {
                    "Node Type": "Index Only Scan",
                    "Index Name": "b_covering",
                    "Heap Fetches": 5,
                    "Plans": [],
                },
            ],
        }
        result = _json_result(plan)
        assert result.heap_fetches == 5
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_json_index_scan_is_a_lookup(self):
        plan = {"Node Type": "Index Scan", "Index Name": "i", "Relation Name": "t", "Plans": []}
        assert _json_result(plan).analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_json_unclassified_relation_blocks_a_covering_claim(self):
        plan = {
            "Node Type": "Nested Loop",
            "Plans": [
                {"Node Type": "Index Only Scan", "Heap Fetches": 0, "Plans": []},
                {"Node Type": "Foreign Scan", "Relation Name": "remote", "Plans": []},
            ],
        }
        assert _json_result(plan).analyze_index_usage() is IndexUsage.UNKNOWN

    def test_json_root_may_be_the_document_or_the_plan(self):
        document = {"Plan": {"Node Type": "Seq Scan", "Plans": []}, "Planning Time": 0.1}
        assert PostgresExplainPlanNode.from_document(document).node_type == "Seq Scan"
        assert PostgresExplainPlanNode.from_document(document["Plan"]).node_type == "Seq Scan"
        assert PostgresExplainPlanNode.from_document("Seq Scan on t") is None


# ---------------------------------------------------------------------------
# Parsing path parity
# ---------------------------------------------------------------------------


class TestParsingParity:
    def test_sync_and_async_backends_share_the_parse_method(self):
        assert PostgresBackend._parse_explain_result is PostgresBackendMixin._parse_explain_result
        assert (
            AsyncPostgresBackend._parse_explain_result is PostgresBackendMixin._parse_explain_result
        )

    def test_the_shared_parse_method_reads_text_and_json(self):
        parser = PostgresBackendMixin()
        text = parser._parse_explain_result(
            [{"QUERY PLAN": line} for line in SEQ_SCAN], "EXPLAIN SELECT ...", 0.0
        )
        assert text.plan is None
        assert text.analyze_index_usage() is IndexUsage.FULL_SCAN

        structured = parser._parse_explain_result(
            _json_document(JSON_COVERING), "EXPLAIN (FORMAT JSON) SELECT ...", 0.0
        )
        assert structured.plan is not None
        assert structured.analyze_index_usage() is IndexUsage.COVERING_INDEX

    def test_a_directly_constructed_result_derives_heap_fetches(self):
        result = PostgresExplainResult(
            raw_rows=[{"QUERY PLAN": line} for line in INDEX_ONLY_SCAN_CLEAN],
            sql="EXPLAIN SELECT ...",
            duration=0.0,
            rows=[PostgresExplainPlanLine(line=line) for line in INDEX_ONLY_SCAN_CLEAN],
        )
        assert result.heap_fetches == 0
        assert result.analyze_index_usage() is IndexUsage.COVERING_INDEX

    def test_an_explicit_heap_fetches_value_is_not_overwritten(self):
        result = _text_result(INDEX_ONLY_SCAN_STALE_VISIBILITY_MAP, heap_fetches=0)
        assert result.heap_fetches == 0
        # The plan itself still proves the heap was touched.
        assert result.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP


# ---------------------------------------------------------------------------
# Summary model
# ---------------------------------------------------------------------------


class TestAccessSummary:
    def test_the_summary_counts_each_access_once(self):
        summary = PostgresPlanAccessSummary.from_text_lines(BITMAP_PAIR)
        assert summary.table_scans == 0
        assert summary.index_lookups == 1
        assert summary.covering_scans == 0
        assert summary.unclassified_relations == 0
        assert summary.verdict is IndexUsage.INDEX_WITH_LOOKUP

    def test_precedence_is_documented_by_the_counts(self):
        summary = PostgresPlanAccessSummary(
            table_scans=1, index_lookups=0, covering_scans=1, heap_fetches=0
        )
        assert summary.verdict is IndexUsage.FULL_SCAN
        summary = PostgresPlanAccessSummary(index_lookups=1, covering_scans=1)
        assert summary.verdict is IndexUsage.INDEX_WITH_LOOKUP
        summary = PostgresPlanAccessSummary(unclassified_relations=1, covering_scans=1)
        assert summary.verdict is IndexUsage.UNKNOWN
        summary = PostgresPlanAccessSummary(covering_scans=1)
        assert summary.verdict is IndexUsage.COVERING_INDEX
        assert PostgresPlanAccessSummary().verdict is IndexUsage.UNKNOWN
