# PostgreSQL Backend Examples

This directory contains example code demonstrating how to use the rhosocial-activerecord expressions with the PostgreSQL backend.

## Directory Structure

```
examples/
├── README.md           # This file
├── conftest.py         # Example metadata configuration
├── ddl/                # Data Definition Language examples
│   ├── __init__.py
│   ├── create_index.py # Create index on existing table
│   └── alter_table.py  # Alter table structure
├── insert/             # INSERT operation examples
│   ├── __init__.py
│   └── batch.py        # Batch insert multiple rows
├── query/              # Query (SELECT) examples
│   ├── __init__.py
│   ├── basic.py        # Basic SELECT with WHERE, ORDER BY, LIMIT
│   ├── join.py         # JOIN multiple tables
│   ├── aggregate.py    # GROUP BY and HAVING
│   ├── subquery.py     # Subquery in WHERE clause
│   ├── window.py       # Window functions (ROW_NUMBER, etc.)
│   ├── text_search.py  # Full-text search (tsvector, tsquery)
│   └── array_func.py   # Array functions
└── types/              # Type-related examples
    ├── __init__.py
    ├── json_basic.py   # JSONB operations
    └── array_basic.py  # Array type operations
```

## Live Regression Walkthroughs

Two examples are operational checks against a disposable server rather than
static snippets:

- `partition_maintenance_regression.py` asks every partition suggestion and
  prints the CREATE/DROP TABLE plans (step roles and SQL, failure policy,
  advisories, sequence dispositions, generated-key prelude, partition child
  tables, foreign keys last).
- `partition_cli_regression.ps1` drives the same operations through the backend
  CLI (`partition status/list/tree/plan/apply`), checking every command's exit
  code.

Both default to a dry run; `--apply` / `-Apply` executes the DDL-bearing chains.

## Example File Format

Each example file follows this structure:

```python
"""
[Title and description of what this example demonstrates.]
"""

# ============================================================
# SECTION: Setup (necessary for execution, reference only)
# ============================================================
# Database connection setup code
# Don't copy this when learning the pattern

# ============================================================
# SECTION: Business Logic (the pattern to learn)
# ============================================================
# Core code demonstrating the expression usage
# Copy this part when applying to your project

# ============================================================
# SECTION: Execution (run the expression)
# ============================================================
# Execute the expression against the backend
# This can be included or omitted depending on needs

# ============================================================
# SECTION: Teardown (necessary for execution, reference only)
# ============================================================
# Cleanup code
# Don't copy this when learning the pattern
```

## Key Principles

1. **Self-contained**: Each example file can be executed independently
2. **Clear sections**: Setup/Teardown are clearly marked as reference only
3. **Pure business logic**: The core expression usage is clean and copyable
4. **No external dependencies**: All setup is within the file itself
5. **Expression-based**: All SQL operations use expression classes, no raw SQL strings

## Environment Variables

The examples use safe defaults for local development:
- `PG_HOST`: PostgreSQL server host (default: localhost)
- `PG_PORT`: PostgreSQL server port (default: 5432)
- `PG_DATABASE`: Database name (default: test)
- `PG_USERNAME`: Username (default: postgres)
- `PG_PASSWORD`: Password (default: empty)

## Running Examples

```bash
# Run a specific example
python -m rhosocial.activerecord.backend.impl.postgres.examples.query.basic

# Run from the examples directory
cd examples
python -m query.basic
```

## For LLM Context

When using these examples as reference:
- Focus on the **SECTION: Business Logic** portion
- The Setup and Teardown sections are boilerplate for execution only
- Copy the business logic pattern to your own project
- All SQL operations use expression classes (CreateTableStatement, InsertStatement, QueryStatement, etc.)

## PostgreSQL-Specific Features

These examples demonstrate PostgreSQL-specific features:
- Full-text search using tsvector and tsquery
- Array types and array functions
- JSONB operations with jsonb_path_query
- Window functions
