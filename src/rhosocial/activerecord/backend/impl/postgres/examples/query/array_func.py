"""
PostgreSQL array functions - array_agg, unnest.
"""

# ============================================================
# SECTION: Setup (necessary for execution, reference only)
# ============================================================
import os
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.config import PostgresConnectionConfig
from rhosocial.activerecord.backend.expression import (
    CreateTableStatement,
    InsertStatement,
    ValuesSource,
    DropTableStatement,
    ColumnNotNullConstraint,
    ColumnPrimaryKeyConstraint,
)
from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.statements import (
    ColumnDefinition,
    ColumnConstraint,
)
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType

if __name__ == "__main__":
    config = PostgresConnectionConfig(
        host=os.getenv('POSTGRES_HOST', 'localhost'),
        port=int(os.getenv('POSTGRES_PORT', '5432')),
        database=os.getenv('POSTGRES_DATABASE', 'test'),
        username=os.getenv('POSTGRES_USER', 'postgres'),
        password=os.getenv('POSTGRES_PASSWORD', ''),
    )
    backend = PostgresBackend(connection_config=config)
    backend.connect()
    dialect = backend.dialect

    drop_table = DropTableStatement(
        dialect=dialect,
        table=Table(dialect, 'orders'),
        if_exists=True,
        cascade=True,
    )
    sql, params = drop_table.to_sql()
    backend.execute(sql, params)

    create_table = CreateTableStatement(
        dialect=dialect,
        table=Table(dialect, 'orders'),
        columns=[
            ColumnDefinition(
                'id',
                'SERIAL',
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                    ColumnConstraint(dialect, branch=ColumnNotNullConstraint(dialect)),
                ],
            ),
            ColumnDefinition('customer_name', 'VARCHAR(100)'),
            ColumnDefinition('tags', 'TEXT[]'),
        ],
    )
    backend.execute(*create_table.to_sql())

    insert_expr = InsertStatement(
        dialect=dialect,
        into=Table(dialect, 'orders'),
        columns=['customer_name', 'tags'],
        source=ValuesSource(
            dialect,
            [
                [Parameter(dialect, 'Alice'), Parameter(dialect, '{urgent,priority,new}')],
                [Parameter(dialect, 'Bob'), Parameter(dialect, '{standard,review}')],
                [Parameter(dialect, 'Charlie'), Parameter(dialect, '{urgent,vip}')],
            ],
        ),
    )
    backend.execute(*insert_expr.to_sql())

    # ============================================================
    # SECTION: Business Logic (the pattern to learn)
    # ============================================================
    from rhosocial.activerecord.backend.expression import (
        QueryStatement, Column,
    )
    from rhosocial.activerecord.backend.expression.objects import Table
    from rhosocial.activerecord.backend.impl.postgres.functions.array import (
        array_length,
        array_to_string,
    )

    # Note: array_length and array_to_string are helper functions that return
    # SQL string fragments. They can be used to compose raw SQL expressions:
    sql_fragment = array_length(dialect, 'tags', 1)
    print(f"array_length SQL: {sql_fragment}")

    sql_fragment = array_to_string(dialect, 'tags', ', ')
    print(f"array_to_string SQL: {sql_fragment}")

    query = QueryStatement(
        dialect=dialect,
        select=[
            Column(dialect, 'customer_name'),
            Column(dialect, 'tags'),
        ],
        from_=Table(dialect, 'orders'),
    )

    sql, params = query.to_sql()
    print(f"SQL: {sql}")
    print(f"Params: {params}")

    # ============================================================
    # SECTION: Execution (run the expression)
    # ============================================================
    options = ExecutionOptions(stmt_type=StatementType.DQL)
    result = backend.execute(sql, params, options=options)
    print(f"Rows returned: {len(result.data) if result.data else 0}")
    for row in result.data or []:
        print(f" {row}")

    # ============================================================
    # SECTION: Teardown (necessary for execution, reference only)
    # ============================================================
    backend.disconnect()
