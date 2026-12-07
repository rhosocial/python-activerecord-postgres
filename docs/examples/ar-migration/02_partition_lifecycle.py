# docs/examples/ar-migration/02_partition_lifecycle.py
"""Backend-specific AR migration example — PostgreSQL: partition lifecycle.

Runs fully OFFLINE: no server, no connection, no ``ctx.apply()``. As in the
build example, we use a connection-free :class:`PostgresDialect` and real
``PostgresPartitionPlan`` policy objects, turn the plan's fields into one
:class:`PartitionRequest` per lifecycle verb, then print the SQL each returned
expression renders via ``expr.to_sql()``. No SQL text is hand-written here.

PostgreSQL lifecycle answers:
  * add a leaf -> ``CREATE TABLE ... PARTITION OF ... FOR VALUES``;
  * drop a leaf -> ``DETACH PARTITION ... CONCURRENTLY`` then ``DROP TABLE``;
  * drop a whole branch -> a single cascading ``DROP TABLE``;
  * retention of a dated RANGE partition -> the same detach-then-drop chain;
  * split / merge / ALTER partitioning scheme have no mechanism — the honest
    answer is ``operations is False``.
"""

from dataclasses import replace
from datetime import date

from rhosocial.activerecord.backend.expression.column_types.column import Column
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
from rhosocial.activerecord.backend.suggestion import PartitionRequest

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


def _drop_request(strategy, plan):
    """A drop request: ``names`` names the leaf; definitions keep leaf/branch facts."""
    specs = _specs(plan)
    request = PartitionRequest.for_drop(
        strategy,
        table=plan.parent,
        names=tuple(spec.name for spec in specs),
    )
    return replace(request, definitions=specs) if specs else request


def render(label, suggestion):
    """Print a suggestion's operations as SQL, or the honest 'no mechanism' answer."""
    print("== %s ==" % label)
    operations = suggestion.operations
    if operations is False:
        print("   <no PostgreSQL mechanism: operations is False>")
        return
    for operation in operations:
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
            PartitionRequest.for_add(
                _strategy(dialect, "RANGE", "created_at"),
                table=orders.parent,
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
            PartitionRequest.for_add(
                _strategy(dialect, "HASH", "tenant"),
                table=events.parent,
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
            PartitionRequest.for_add(
                _strategy(dialect, "LIST", "status"),
                table=tickets.parent,
                definitions=_specs(tickets),
            )
        ),
    )

    # 2) Drop a leaf: detach concurrently first, then drop the now-standalone table.
    render(
        "drop RANGE leaf (detach -> drop)",
        dialect.suggest_partition_drop(
            _drop_request(_strategy(dialect, "RANGE", "created_at"), orders)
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
            _drop_request(_strategy(dialect, "HASH", "tenant"), tree)
        ),
    )

    # 3) Retention: retire a dated RANGE partition by detaching then dropping it.
    render(
        "retire dated RANGE partition",
        dialect.suggest_partition_retention(
            PartitionRequest.for_retention(
                _strategy(dialect, "RANGE", "created_at"),
                table=orders.parent,
                definitions=_specs(orders),
            )
        ),
    )
    # Retention is a date-bound notion: LIST has no such mechanism.
    render(
        "retention on LIST (unsupported)",
        dialect.suggest_partition_retention(
            PartitionRequest.for_retention(
                _strategy(dialect, "LIST", "status"),
                table=tickets.parent,
                definitions=_specs(tickets),
            )
        ),
    )

    # 4) Mechanisms PostgreSQL does not provide.
    render(
        "REMOVE PARTITIONING (unsupported)",
        dialect.suggest_partition_remove_partitioning(
            PartitionRequest.for_remove_partitioning(
                _strategy(dialect, "RANGE", "created_at"),
                table=orders.parent,
            )
        ),
    )
    render(
        "split partition (unsupported)",
        dialect.suggest_partition_split(
            PartitionRequest.for_split(
                _strategy(dialect, "RANGE", "created_at"),
                table=orders.parent,
            )
        ),
    )
    render(
        "merge partitions (unsupported)",
        dialect.suggest_partition_merge(
            PartitionRequest.for_merge(
                _strategy(dialect, "RANGE", "created_at"),
                table=orders.parent,
            )
        ),
    )


if __name__ == "__main__":
    main()
