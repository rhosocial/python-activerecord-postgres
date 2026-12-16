# docs/examples/ar-migration/02_partition_lifecycle.py
"""Backend-specific AR migration example -- PostgreSQL: partition lifecycle.

Runs fully OFFLINE: no server, no connection, no ``ctx.apply()``. As in the
build example, we use a connection-free :class:`PostgresDialect` and real
``PostgresPartitionPlan`` policy objects, turn the plan's fields into each
operation's own request class, then print the SQL each answer renders via
``expr.to_sql()``. No SQL text is hand-written here.

Every answer is a ``Partition<Operation>Suggestion``: ``status`` / ``state``
say whether it was satisfied or refused, ``operations`` carries the renderable
chain, and ``property_reports`` / ``alternatives`` explain what PostgreSQL
could not honour.
"""

from datetime import date

from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    PartitionByHashClause,
    PartitionByListClause,
    PartitionByRangeClause,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.partition import (
    HashBranch,
    HashPolicy,
    ListPolicy,
    PostgresPartitionPlan,
    RangePolicy,
)
from rhosocial.activerecord.backend.suggestion import (
    PartitionAddRequest,
    PartitionDropRequest,
    PartitionMergeRequest,
    PartitionRemovePartitioningRequest,
    PartitionRetentionRequest,
    PartitionSplitRequest,
    SuggestionValueState,
)

_CLAUSE_TYPES = {
    "RANGE": PartitionByRangeClause,
    "LIST": PartitionByListClause,
    "HASH": PartitionByHashClause,
}


def _strategy(dialect, word, *columns):
    """A strategy clause carrying ``word`` over the given key columns."""
    return _CLAUSE_TYPES[word](dialect, [Column(dialect, name) for name in columns])


def _specs(plan):
    """The concrete partition specs a plan yields, as request definitions."""
    return tuple(plan.iter_specs())


def _drop_request(dialect, strategy, plan):
    """A drop request: ``names`` names the leaf."""
    specs = _specs(plan)
    return PartitionDropRequest(
        strategy,
        table=Table(dialect, plan.parent),
        names=tuple(spec.name for spec in specs),
    )


def render(label, suggestion):
    """Print a suggestion's answer and every expression it carries."""
    print("== %s ==" % label)
    print("   %s / %s" % (suggestion.status.value, suggestion.state.value))
    for report in suggestion.property_reports:
        if not report.honoured:
            print("   %s: %s" % (report.name.value, report.reason))
    if suggestion.alternatives:
        print(
            "   alternatives: "
            + ", ".join(item.value for item in suggestion.alternatives)
        )
    if suggestion.state is not SuggestionValueState.VALUED:
        return
    for operation in suggestion.operations:
        print("   " + operation.to_sql()[0])


def main():
    dialect = PostgresDialect(version=(14, 0, 0))

    # A dated RANGE plan: the only plan shape retention has a mechanism for.
    orders = PostgresPartitionPlan(
        parent="orders",
        method="RANGE",
        columns=("created_at",),
        schema="public",
        policy=RangePolicy(bounds=((date(2024, 1, 1), date(2024, 2, 1)),)),
    )

    # 1) Add one partition: CREATE TABLE ... PARTITION OF ... FOR VALUES.
    render(
        "add RANGE leaf (orders_2024_01_01)",
        dialect.suggest_partition_add(
            PartitionAddRequest(
                _strategy(dialect, "RANGE", "created_at"),
                table=Table(dialect, orders.parent),
                definitions=_specs(orders),
            )
        ),
    )

    # HASH and LIST add use the same statement with different FOR VALUES forms.
    events = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns=("tenant",),
        policy=HashPolicy(modulus=4, remainders=(0,)),
    )
    render(
        "add HASH leaf (MODULUS/REMAINDER)",
        dialect.suggest_partition_add(
            PartitionAddRequest(
                _strategy(dialect, "HASH", "tenant"),
                table=Table(dialect, events.parent),
                definitions=_specs(events),
            )
        ),
    )

    tickets = PostgresPartitionPlan(
        parent="tickets",
        method="LIST",
        columns=("status",),
        policy=ListPolicy(groups=(("open",),)),
    )
    render(
        "add LIST leaf (FOR VALUES IN)",
        dialect.suggest_partition_add(
            PartitionAddRequest(
                _strategy(dialect, "LIST", "status"),
                table=Table(dialect, tickets.parent),
                definitions=_specs(tickets),
            )
        ),
    )

    # 2) Drop a leaf: detach concurrently first, then drop the now-standalone table.
    render(
        "drop RANGE leaf (detach -> drop)",
        dialect.suggest_partition_drop(
            _drop_request(dialect, _strategy(dialect, "RANGE", "created_at"), orders)
        ),
    )

    # A branch carrying subpartitions goes through one cascading DROP instead.
    tree = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns=("tenant",),
        modulus=2,
        branches=(
            HashBranch(0, child=RangePolicy(bounds=((date(2024, 1, 1), date(2024, 2, 1)),))),
        ),
    )
    render(
        "drop subtree (cascading DROP)",
        dialect.suggest_partition_drop(
            _drop_request(dialect, _strategy(dialect, "HASH", "tenant"), tree)
        ),
    )

    # 3) Retention: retire a dated RANGE partition by detaching then dropping it.
    render(
        "retire dated RANGE partition",
        dialect.suggest_partition_retention(
            PartitionRetentionRequest(
                _strategy(dialect, "RANGE", "created_at"),
                table=Table(dialect, orders.parent),
                definitions=_specs(orders),
                cutoff=date(2024, 2, 1),
            )
        ),
    )
    # Retention is a date-bound notion: LIST has no such mechanism.
    render(
        "retention on LIST (unsupported)",
        dialect.suggest_partition_retention(
            PartitionRetentionRequest(
                _strategy(dialect, "LIST", "status"),
                table=Table(dialect, tickets.parent),
                definitions=_specs(tickets),
                cutoff=date(2024, 2, 1),
            )
        ),
    )

    # 4) Operations whose mechanism PostgreSQL may not provide. The answer says
    # which property it could not honour; it is never a bare False.
    render(
        "REMOVE PARTITIONING",
        dialect.suggest_partition_remove_partitioning(
            PartitionRemovePartitioningRequest(
                _strategy(dialect, "RANGE", "created_at"),
                table=Table(dialect, orders.parent),
            )
        ),
    )
    render(
        "split partition",
        dialect.suggest_partition_split(
            PartitionSplitRequest(
                _strategy(dialect, "RANGE", "created_at"),
                table=Table(dialect, orders.parent),
            )
        ),
    )
    render(
        "merge partitions",
        dialect.suggest_partition_merge(
            PartitionMergeRequest(
                _strategy(dialect, "RANGE", "created_at"),
                table=Table(dialect, orders.parent),
            )
        ),
    )


if __name__ == "__main__":
    main()
