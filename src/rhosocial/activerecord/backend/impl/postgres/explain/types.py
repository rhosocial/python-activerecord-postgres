# src/rhosocial/activerecord/backend/impl/postgres/explain/types.py
"""PostgreSQL-specific EXPLAIN result types.

PostgreSQL's default TEXT output returns one row per plan line, each row having
a single column named ``QUERY PLAN``.  ``FORMAT JSON`` (the format this dialect
recommends) returns one row whose cell is a document tree; the backend parses
it into :class:`PostgresExplainPlanNode` and exposes the root as
:attr:`PostgresExplainResult.plan`.

Index-usage analysis classifies plan **nodes**, never the concatenated plan
text.  A real plan contains identifiers and filter literals that spell plan
keywords -- ``Filter: (note = 'index scan'::text)`` or a column named
``index_only_scan`` -- and substring tests over the joined text cannot tell
those from an actual node.  The classification rules are:

* Only a line that begins with a known plan-node label (see
  :class:`PostgresPlanNodeCatalogue`) is a node.  ``Filter:``, ``Index Cond:``,
  ``Heap Fetches:``, ``Sort Key:`` and every other ``Key: value`` attribute
  line is a detail line and never produces a verdict.
* Each node contributes at most one *relation access*:
  ``Seq Scan`` is a full table scan; ``Index Scan`` and the bitmap pair are
  index accesses that fetch heap rows (a ``Bitmap Heap Scan`` is a heap access
  even when its index child is not shown -- the bitmap can come from a
  ``BitmapAnd``/``BitmapOr`` beneath it); ``Index Only Scan`` is a covering
  access unless its ``Heap Fetches`` counter proves heap rows were fetched.
* The verdict is per plan, aggregated from the relation accesses with a fixed
  precedence (see :attr:`PostgresPlanAccessSummary.verdict`).
"""

import json
from enum import Enum
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, Field, model_validator

from rhosocial.activerecord.backend.explain.types import BaseExplainResult
from rhosocial.activerecord.backend.explain.usage import IndexUsage


class PostgresPlanNodeKind(str, Enum):
    """The relation access a PostgreSQL plan-node label implies."""

    TABLE_SCAN = "table_scan"
    INDEX_LOOKUP = "index_lookup"
    BITMAP_HEAP_SCAN = "bitmap_heap_scan"
    BITMAP_INDEX_SCAN = "bitmap_index_scan"
    COVERING = "covering"
    RELATION_UNCLASSIFIED = "relation_unclassified"
    STRUCTURAL = "structural"


class PostgresPlanNodeCatalogue:
    """PostgreSQL's plan-node vocabulary and the access each label implies.

    ``NODE_KINDS`` is the single source of truth: a label absent from it is not
    a node label, so a line beginning with it is never treated as a node.
    Labels are matched longest first, which keeps ``Hash Join`` from degrading
    to ``Hash`` and ``Index Scan Backward`` from degrading to ``Index Scan``.

    Node lines whose own access cannot be decided from the plan -- ``Tid Scan``
    fetches heap rows without an index, ``Foreign Scan`` and ``Custom Scan``
    have access rules the plan does not state -- are marked unclassified and
    block a covering verdict.  Nodes that only wrap other nodes (``CTE Scan``,
    ``Subquery Scan``, ``Values Scan``, ``Function Scan``, ``WorkTable Scan``,
    ``Named Tuplestore Scan``) are structural: their children carry the real
    relation accesses.
    """

    NODE_KINDS: Dict[str, PostgresPlanNodeKind] = {
        # Table scans: the relation is read in full with no index.
        "Seq Scan": PostgresPlanNodeKind.TABLE_SCAN,
        "Parallel Seq Scan": PostgresPlanNodeKind.TABLE_SCAN,
        # Index accesses that fetch heap rows.
        "Index Scan": PostgresPlanNodeKind.INDEX_LOOKUP,
        "Index Scan Backward": PostgresPlanNodeKind.INDEX_LOOKUP,
        "Parallel Index Scan": PostgresPlanNodeKind.INDEX_LOOKUP,
        # The bitmap pair: the heap scan reads rows the index scan selected.
        "Bitmap Heap Scan": PostgresPlanNodeKind.BITMAP_HEAP_SCAN,
        "Parallel Bitmap Heap Scan": PostgresPlanNodeKind.BITMAP_HEAP_SCAN,
        "Bitmap Index Scan": PostgresPlanNodeKind.BITMAP_INDEX_SCAN,
        # Covering accesses.
        "Index Only Scan": PostgresPlanNodeKind.COVERING,
        "Parallel Index Only Scan": PostgresPlanNodeKind.COVERING,
        # Relation accesses the plan does not let us classify.
        "Tid Scan": PostgresPlanNodeKind.RELATION_UNCLASSIFIED,
        "Tid Range Scan": PostgresPlanNodeKind.RELATION_UNCLASSIFIED,
        "Sample Scan": PostgresPlanNodeKind.RELATION_UNCLASSIFIED,
        "Foreign Scan": PostgresPlanNodeKind.RELATION_UNCLASSIFIED,
        "Custom Scan": PostgresPlanNodeKind.RELATION_UNCLASSIFIED,
        # Wrapper nodes: their children carry the relation access.
        "CTE Scan": PostgresPlanNodeKind.STRUCTURAL,
        "Subquery Scan": PostgresPlanNodeKind.STRUCTURAL,
        "Values Scan": PostgresPlanNodeKind.STRUCTURAL,
        "Function Scan": PostgresPlanNodeKind.STRUCTURAL,
        "WorkTable Scan": PostgresPlanNodeKind.STRUCTURAL,
        "Named Tuplestore Scan": PostgresPlanNodeKind.STRUCTURAL,
        # Operators, joins, sorts, aggregation and execution machinery.
        "Aggregate": PostgresPlanNodeKind.STRUCTURAL,
        "Partial Aggregate": PostgresPlanNodeKind.STRUCTURAL,
        "Finalize Aggregate": PostgresPlanNodeKind.STRUCTURAL,
        "GroupAggregate": PostgresPlanNodeKind.STRUCTURAL,
        "HashAggregate": PostgresPlanNodeKind.STRUCTURAL,
        "MixedAggregate": PostgresPlanNodeKind.STRUCTURAL,
        "Group": PostgresPlanNodeKind.STRUCTURAL,
        "Unique": PostgresPlanNodeKind.STRUCTURAL,
        "WindowAgg": PostgresPlanNodeKind.STRUCTURAL,
        "Sort": PostgresPlanNodeKind.STRUCTURAL,
        "Incremental Sort": PostgresPlanNodeKind.STRUCTURAL,
        "Limit": PostgresPlanNodeKind.STRUCTURAL,
        "LockRows": PostgresPlanNodeKind.STRUCTURAL,
        "SetOp": PostgresPlanNodeKind.STRUCTURAL,
        "Recursive Union": PostgresPlanNodeKind.STRUCTURAL,
        "Nested Loop": PostgresPlanNodeKind.STRUCTURAL,
        "Hash Join": PostgresPlanNodeKind.STRUCTURAL,
        "Merge Join": PostgresPlanNodeKind.STRUCTURAL,
        "Hash": PostgresPlanNodeKind.STRUCTURAL,
        "Materialize": PostgresPlanNodeKind.STRUCTURAL,
        "Memoize": PostgresPlanNodeKind.STRUCTURAL,
        "Append": PostgresPlanNodeKind.STRUCTURAL,
        "Parallel Append": PostgresPlanNodeKind.STRUCTURAL,
        "Merge Append": PostgresPlanNodeKind.STRUCTURAL,
        "BitmapAnd": PostgresPlanNodeKind.STRUCTURAL,
        "BitmapOr": PostgresPlanNodeKind.STRUCTURAL,
        "Gather": PostgresPlanNodeKind.STRUCTURAL,
        "Gather Merge": PostgresPlanNodeKind.STRUCTURAL,
        "ProjectSet": PostgresPlanNodeKind.STRUCTURAL,
        "Result": PostgresPlanNodeKind.STRUCTURAL,
        "ModifyTable": PostgresPlanNodeKind.STRUCTURAL,
    }

    @classmethod
    def is_node_label(cls, text: str) -> bool:
        """Whether *text* is exactly a known plan-node label."""
        return text in cls.NODE_KINDS

    @classmethod
    def match_node_label(cls, text: str) -> Optional[str]:
        """Return the longest known node label that starts *text*, if any.

        The label must be followed by the end of the line, a space or an
        opening parenthesis, so ``hash`` never matches ``hashed``.
        """
        matched: Optional[str] = None
        for label in cls.NODE_KINDS:
            starts = text == label or text.startswith(label + " ") or text.startswith(label + "(")
            if starts and (matched is None or len(label) > len(matched)):
                matched = label
        return matched

    @classmethod
    def access_kind(cls, label: str) -> PostgresPlanNodeKind:
        """The relation access implied by *label* (structural when unknown)."""
        return cls.NODE_KINDS.get(label, PostgresPlanNodeKind.STRUCTURAL)


class PostgresExplainPlanLine(BaseModel):
    """One line from PostgreSQL's plain-text EXPLAIN output.

    The column returned by psycopg is named ``"QUERY PLAN"`` (case-sensitive).
    The field is aliased as ``line`` for convenience.
    """

    line: str

    model_config = {"populate_by_name": True}

    def plan_text(self) -> str:
        """The line without leading indentation or the ``->`` child marker."""
        text = self.line.strip()
        if text.startswith("->"):
            text = text[2:].strip()
        return text

    def attribute_key(self) -> Optional[str]:
        """Return the ``Key`` of an attribute line ``Key: value``, else ``None``.

        A node line carries its cost estimate after the label
        (``Seq Scan on t  (cost=0.00..8.27 rows=1 width=4)``) and has no key
        before the first colon; attribute lines such as ``Index Cond: (...)``
        or ``Heap Fetches: 0`` do.
        """
        text = self.plan_text()
        if not text or text.startswith("("):
            return None
        key, separator, _value = text.partition(":")
        if not separator:
            return None
        key = key.strip()
        if not key or "(" in key or "  " in key:
            return None
        return key

    def node_label(self) -> Optional[str]:
        """Return the plan-node label this line starts with, else ``None``.

        Attribute lines never return a label here, so ``Hash Cond: (...)`` is
        a detail of a ``Hash`` node rather than a ``Hash`` node of its own.
        """
        text = self.plan_text()
        if not text:
            return None
        key = self.attribute_key()
        if key is not None and not PostgresPlanNodeCatalogue.is_node_label(key):
            return None
        return PostgresPlanNodeCatalogue.match_node_label(text)


class PostgresPlanTextNode:
    """One plan node recovered from TEXT output, with its attribute lines."""

    def __init__(self, label: str, indent: int) -> None:
        self.label = label
        self.indent = indent
        self.attributes: Dict[str, str] = {}

    def integer_attribute(self, key: str) -> Optional[int]:
        """The integer value of attribute *key*, or ``None`` when absent."""
        value = self.attributes.get(key)
        if value is None:
            return None
        try:
            return int(value.strip())
        except ValueError:
            return None

    def relation_access(self) -> Optional["PostgresPlanRelationAccess"]:
        """The relation access this node contributes, if it is one."""
        kind = PostgresPlanNodeCatalogue.access_kind(self.label)
        if kind is PostgresPlanNodeKind.STRUCTURAL:
            return None
        return PostgresPlanRelationAccess(
            kind=kind, heap_fetches=self.integer_attribute("Heap Fetches")
        )


class PostgresPlanTextTree:
    """The node lines of a TEXT plan, recovered line by line.

    TEXT output expresses nesting with indentation (child nodes are indented
    deeper, usually behind a ``->`` marker), so the enclosing nodes of a line
    are the ones with a smaller indent.  Attribute lines attach to the last
    node seen, which is the node they describe.
    """

    def __init__(self, nodes: List[PostgresPlanTextNode]) -> None:
        self.nodes = nodes

    @classmethod
    def from_lines(cls, lines: Sequence[str]) -> "PostgresPlanTextTree":
        """Parse *lines* into nodes and their attributes."""
        nodes: List[PostgresPlanTextNode] = []
        current: Optional[PostgresPlanTextNode] = None
        for raw in lines:
            line = PostgresExplainPlanLine(line=raw)
            text = line.plan_text()
            if not text:
                continue
            label = line.node_label()
            if label is not None:
                indent = len(raw) - len(raw.lstrip())
                current = PostgresPlanTextNode(label, indent)
                nodes.append(current)
                continue
            key = line.attribute_key()
            if key is not None and current is not None:
                current.attributes[key] = text.partition(":")[2].strip()
        return cls(nodes)

    def relation_accesses(self) -> List["PostgresPlanRelationAccess"]:
        """Every relation access in this plan, parents resolved by indent.

        A ``Bitmap Index Scan`` inside a ``Bitmap Heap Scan`` subtree is the
        index side of that heap access, not a second access: the pair is one
        index lookup.  A ``Bitmap Index Scan`` without a heap-scan ancestor is
        counted as a lookup on its own, because a bitmap never returns tuples
        by itself.
        """
        accesses: List[PostgresPlanRelationAccess] = []
        ancestors: List[PostgresPlanTextNode] = []
        for node in self.nodes:
            while ancestors and ancestors[-1].indent >= node.indent:
                ancestors.pop()
            kind = PostgresPlanNodeCatalogue.access_kind(node.label)
            inside_bitmap_heap = any(
                PostgresPlanNodeCatalogue.access_kind(ancestor.label)
                is PostgresPlanNodeKind.BITMAP_HEAP_SCAN
                for ancestor in ancestors
            )
            absorbed = kind is PostgresPlanNodeKind.BITMAP_INDEX_SCAN and inside_bitmap_heap
            if not absorbed:
                access = node.relation_access()
                if access is not None:
                    accesses.append(access)
            ancestors.append(node)
        return accesses


class PostgresPlanRelationAccess(BaseModel):
    """One relation access recovered from a plan node."""

    kind: PostgresPlanNodeKind
    heap_fetches: Optional[int] = None


class PostgresPlanAccessSummary(BaseModel):
    """The relation accesses of one plan, aggregated into a verdict.

    ``heap_fetches`` is the total ``Heap Fetches`` counter the plan reported
    (sum across every index-only scan; each node's counter is its own heap
    tuple count, so the total is the heap work the plan did).  ``None`` means
    the plan carried no ANALYZE counters at all -- a plain plan never does.

    The verdict is per plan and uses a fixed precedence, because a plan can
    contain several relation accesses:

    1. any table scan -> ``FULL_SCAN``.  One fully scanned relation is the
       fact users act on (it is the docs' "sequential scan detected" smoke
       test), even when a join's other side uses a covering index.
    2. else any access that fetches heap rows (``Index Scan``, the bitmap
       pair, or an ``Index Only Scan`` whose ``Heap Fetches`` counter is
       above zero) -> ``INDEX_WITH_LOOKUP``.  A covering access beside a
       lookup one no longer covers the plan as a whole.
    3. else an unclassified relation access (``Foreign Scan``, ``Tid Scan``,
       ...) -> ``UNKNOWN``; the plan cannot prove the covering claim.
    4. else covering accesses -> ``COVERING_INDEX``.  Coverage is proven when
       ANALYZE counters are present (then every such node reported
       ``Heap Fetches: 0``); without ANALYZE the plan shape is covering and
       the visibility map is unverified, which
       :attr:`PostgresExplainResult.heap_fetches` exposes as ``None``.
    5. else (no relation access, including empty plans) -> ``UNKNOWN``.
    """

    table_scans: int = 0
    index_lookups: int = 0
    covering_scans: int = 0
    unclassified_relations: int = 0
    heap_fetches: Optional[int] = None

    @property
    def verdict(self) -> IndexUsage:
        """The plan-level index-usage verdict for this summary."""
        if self.table_scans:
            return IndexUsage.FULL_SCAN
        if self.index_lookups:
            return IndexUsage.INDEX_WITH_LOOKUP
        if self.unclassified_relations:
            return IndexUsage.UNKNOWN
        if self.covering_scans:
            return IndexUsage.COVERING_INDEX
        return IndexUsage.UNKNOWN

    @classmethod
    def from_accesses(
        cls, accesses: Sequence[PostgresPlanRelationAccess]
    ) -> "PostgresPlanAccessSummary":
        """Aggregate relation *accesses* into one summary."""
        table_scans = 0
        index_lookups = 0
        covering_scans = 0
        unclassified_relations = 0
        heap_fetches: Optional[int] = None
        for access in accesses:
            if access.heap_fetches is not None:
                heap_fetches = (heap_fetches or 0) + access.heap_fetches
            kind = access.kind
            if kind is PostgresPlanNodeKind.TABLE_SCAN:
                table_scans += 1
            elif kind in (
                PostgresPlanNodeKind.INDEX_LOOKUP,
                PostgresPlanNodeKind.BITMAP_HEAP_SCAN,
                PostgresPlanNodeKind.BITMAP_INDEX_SCAN,
            ):
                index_lookups += 1
            elif kind is PostgresPlanNodeKind.COVERING:
                # A covering node whose runtime counter proves heap accesses
                # is a lookup in fact, whatever the plan shape says.
                if access.heap_fetches is not None and access.heap_fetches > 0:
                    index_lookups += 1
                else:
                    covering_scans += 1
            elif kind is PostgresPlanNodeKind.RELATION_UNCLASSIFIED:
                unclassified_relations += 1
        return cls(
            table_scans=table_scans,
            index_lookups=index_lookups,
            covering_scans=covering_scans,
            unclassified_relations=unclassified_relations,
            heap_fetches=heap_fetches,
        )

    @classmethod
    def from_text_lines(cls, lines: Sequence[str]) -> "PostgresPlanAccessSummary":
        """Aggregate the relation accesses of a TEXT plan."""
        tree = PostgresPlanTextTree.from_lines(lines)
        return cls.from_accesses(tree.relation_accesses())

    @classmethod
    def from_plan_node(cls, root: "PostgresExplainPlanNode") -> "PostgresPlanAccessSummary":
        """Aggregate the relation accesses of a structured (JSON) plan."""
        return cls.from_accesses(root.relation_accesses())


class PostgresExplainPlanNode(BaseModel):
    """One node of a structured ``EXPLAIN (FORMAT JSON)`` plan.

    Only the facts the analysis needs are declared; every other key the server
    emits (costs, buffer counts, runtime timing, ...) is retained by the model
    as an extra and kept out of the logic.  A ``Bitmap Index Scan`` below a
    ``Bitmap Heap Scan`` is the index side of that one heap access; the
    analysis absorbs it.  Node types are matched exactly, as PostgreSQL spells
    them.
    """

    node_type: str = Field(alias="Node Type")
    index_name: Optional[str] = Field(default=None, alias="Index Name")
    relation_name: Optional[str] = Field(default=None, alias="Relation Name")
    alias: Optional[str] = Field(default=None, alias="Alias")
    heap_fetches: Optional[int] = Field(default=None, alias="Heap Fetches")
    plans: List["PostgresExplainPlanNode"] = Field(default_factory=list, alias="Plans")

    model_config = {"populate_by_name": True, "extra": "allow"}

    @classmethod
    def from_document(cls, document: Any) -> Optional["PostgresExplainPlanNode"]:
        """Return the plan root of a JSON document, or ``None`` if it is not one.

        Accepts the shapes psycopg hands back: the list-wrapped document of
        ``EXPLAIN (FORMAT JSON)``, the document itself, a nested ``Plan``
        value, or the document as an unparsed string.  A string that does not
        begin with ``[`` or ``{`` is not JSON, so TEXT/XML/YAML cells are
        never harmed by this probe.
        """
        if document is None:
            return None
        if isinstance(document, str):
            stripped = document.strip()
            if not stripped or stripped[0] not in "[{":
                return None
            try:
                document = json.loads(stripped)
            except ValueError:
                return None
        if isinstance(document, (list, tuple)):
            return cls.from_document(document[0]) if document else None
        if isinstance(document, dict):
            if "Plan" in document:
                return cls.from_document(document["Plan"])
            if "Node Type" in document:
                return cls.model_validate(document)
        return None

    def relation_accesses(self) -> List[PostgresPlanRelationAccess]:
        """Every relation access in this node's subtree.

        ``inside_bitmap_heap`` travels down the subtree, so every
        ``Bitmap Index Scan`` under a ``Bitmap Heap Scan`` (directly or behind
        ``BitmapAnd``/``BitmapOr``) is absorbed by that heap access.
        """
        accesses: List[PostgresPlanRelationAccess] = []
        pending: List[Tuple["PostgresExplainPlanNode", bool]] = [(self, False)]
        while pending:
            node, inside_bitmap_heap = pending.pop()
            kind = PostgresPlanNodeCatalogue.access_kind(node.node_type)
            if kind is PostgresPlanNodeKind.BITMAP_HEAP_SCAN:
                inside_bitmap_heap = True
            absorbed = kind is PostgresPlanNodeKind.BITMAP_INDEX_SCAN and inside_bitmap_heap
            if not absorbed and kind is not PostgresPlanNodeKind.STRUCTURAL:
                accesses.append(
                    PostgresPlanRelationAccess(kind=kind, heap_fetches=node.heap_fetches)
                )
            for child in node.plans:
                pending.append((child, inside_bitmap_heap))
        return accesses


class PostgresExplainResult(BaseExplainResult):
    """PostgreSQL EXPLAIN result.

    ``rows`` holds the lines of a TEXT plan.  ``plan`` holds the structured
    root when the server answered ``FORMAT JSON``; it is ``None`` for TEXT,
    XML and YAML, whose cells are prose that the backend does not model (their
    analysis verdicts are therefore ``unknown``).  ``heap_fetches`` is the
    summed ``Heap Fetches`` counter of the plan, or ``None`` when the plan
    carried no ANALYZE counters.

    For JSON, ``rows`` is empty and ``plan`` carries the tree; for TEXT,
    ``plan`` is ``None`` and ``rows`` carries the lines.  When a caller
    supplies both, the structured plan wins.
    """

    rows: List[PostgresExplainPlanLine] = []
    plan: Optional[PostgresExplainPlanNode] = None
    heap_fetches: Optional[int] = None

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def fill_heap_fetches(self) -> "PostgresExplainResult":
        """Take ``heap_fetches`` from the plan when a caller left it unset."""
        if self.heap_fetches is None:
            self.heap_fetches = self.access_summary().heap_fetches
        return self

    # ------------------------------------------------------------------
    # Parsing
    # ------------------------------------------------------------------

    @staticmethod
    def raw_plan_cell(row: Any) -> Any:
        """The ``QUERY PLAN`` cell of one raw row, or the row itself."""
        if isinstance(row, dict):
            return row.get("QUERY PLAN")
        return row

    @classmethod
    def plan_text_lines(cls, raw_rows: Sequence[Dict[str, Any]]) -> List[str]:
        """Split every ``QUERY PLAN`` cell into its text lines."""
        lines: List[str] = []
        for row in raw_rows:
            cell = cls.raw_plan_cell(row)
            if cell is None:
                continue
            text = cell if isinstance(cell, str) else str(cell)
            lines.extend(text.splitlines() or [text])
        return lines

    @classmethod
    def parse_structured_plan(
        cls, raw_rows: Sequence[Dict[str, Any]]
    ) -> Optional[PostgresExplainPlanNode]:
        """The plan root of a JSON answer, or ``None`` for a non-JSON answer."""
        if not raw_rows:
            return None
        return PostgresExplainPlanNode.from_document(cls.raw_plan_cell(raw_rows[0]))

    @classmethod
    def from_raw_rows(
        cls, raw_rows: Sequence[Dict[str, Any]], sql: str, duration: float
    ) -> "PostgresExplainResult":
        """Create a result from the rows ``fetch_all()`` returned.

        The cell's shape decides the path: a JSON document (a list, a dict, or
        its textual spelling) becomes :attr:`plan`; anything else is kept as
        text lines in :attr:`rows`.
        """
        plan = cls.parse_structured_plan(raw_rows)
        rows = (
            []
            if plan is not None
            else [PostgresExplainPlanLine(line=line) for line in cls.plan_text_lines(raw_rows)]
        )
        return cls(raw_rows=list(raw_rows), sql=sql, duration=duration, rows=rows, plan=plan)

    # ------------------------------------------------------------------
    # Index-usage analysis
    # ------------------------------------------------------------------

    def access_summary(self) -> PostgresPlanAccessSummary:
        """Aggregate this result's relation accesses into a summary."""
        if self.plan is not None:
            return PostgresPlanAccessSummary.from_plan_node(self.plan)
        return PostgresPlanAccessSummary.from_text_lines([row.line for row in self.rows])

    def analyze_index_usage(self) -> IndexUsage:
        """Classify the plan's index usage.

        Returns one :class:`IndexUsage` member: ``FULL_SCAN``,
        ``INDEX_WITH_LOOKUP``, ``COVERING_INDEX`` or ``UNKNOWN``.  This is a
        per-plan verdict; see :class:`PostgresPlanAccessSummary` for the
        precedence and for why a covering verdict does not require ANALYZE
        counters (``heap_fetches is None`` marks the unverified visibility
        map).
        """
        return self.access_summary().verdict

    @property
    def is_full_scan(self) -> bool:
        """``True`` when the plan contains a full table scan."""
        return self.analyze_index_usage().is_full_scan

    @property
    def is_index_used(self) -> bool:
        """``True`` when the plan uses an index (covering or with lookup)."""
        return self.analyze_index_usage().is_index_used

    @property
    def is_covering_index(self) -> bool:
        """``True`` when every index access covers its relation."""
        return self.analyze_index_usage().is_covering_index


__all__ = [
    "PostgresExplainPlanLine",
    "PostgresExplainPlanNode",
    "PostgresExplainResult",
    "PostgresPlanAccessSummary",
    "PostgresPlanNodeCatalogue",
    "PostgresPlanNodeKind",
    "PostgresPlanRelationAccess",
    "PostgresPlanTextNode",
    "PostgresPlanTextTree",
]
