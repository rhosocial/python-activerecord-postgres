# RETURNING Clause

PostgreSQL's RETURNING clause returns data from modified rows.

## INSERT RETURNING

```python
user = User(name="John", email="john@example.com")
user.save()

# The user object now contains all generated values
print(user.id)        # Auto-generated
print(user.created_at)  # Default value
```

## UPDATE RETURNING

```python
# Update with returning
result = User.query().where(
    User.c.id == 1
).update(name="Jane")

# Returns updated rows
```

## DELETE RETURNING

```python
# Delete with returning
result = User.query().where(
    User.c.id == 1
).delete()

# Returns deleted rows
```

## Write read-back and bulk scope

PostgreSQL has no `last_insert_id`, so a generated key comes from `INSERT ...
RETURNING` or not at all. The dialect's `suggest_dml_returning` answers per
operation, gated by the matching `supports_returning_insert/update/delete`
probe (all three exist from 8.2):

- INSERT, UPDATE and DELETE answer an immediate row (`mechanism=IMMEDIATE`,
  `result=ROW`, `columns=ANY`) when their probe is true;
- a single-row write gets `scope=SINGLE`;
- a bulk write gets `scope=PER_ROW` — one row is returned per written row, so
  every model can be backfilled.

Without the immediate row, the answer is `FOLLOW_UP`, and the operation decides
when that read runs:

- INSERT reads **after the write**; a caller-supplied key reads by
  `PRIMARY_KEY`, otherwise a natural key reads by `NATURAL_KEY`, and with
  neither key the answer is `NONE` (there is nothing to identify the row by);
- UPDATE reads **after the write**, by `PRIMARY_KEY` when the caller has one,
  otherwise by the `WRITE_PREDICATE` it just ran;
- DELETE reads **before the write**, by `PRIMARY_KEY` or `WRITE_PREDICATE` —
  once the DELETE commits the row is gone, so a later read finds nothing.

A refusal is never silent either: `NONE` names the reason and the
`DMLReturningFallback` kind that would produce a result — `WRITABLE_OBJECT` for
a view, `NEWER_VERSION` for a pre-8.2 server, `SUPPLY_KEY` for a request that
carries no key — while the words themselves stay in the `reason`.

`FOLLOW_UP` is never a bare promise: it carries a `FollowUpReadPlan` with the
`timing`, the `key_source` and whether the read takes a row lock. A single-row
follow-up uses `SINGLE` scope and shares the write's transaction: the read must
see the version the write produced, and no weaker guarantee can promise "the row
you wrote". A before-write read additionally takes a row lock (`lock=ROW`) so the
captured row is the row the DELETE removes; an after-write read takes no lock
(`lock=NONE`), because the write already holds the row until commit. Every
other mechanism carries no plan. See the core
[DML write-back](https://github.com/rhosocial/python-activerecord/blob/main/docs/en_US/backend/dml_returning.md)
chapter for the full decision flow.

## Use Cases

1. **Get auto-generated IDs**: Retrieve serial/identity values after INSERT
2. **Audit changes**: Log the actual values that were modified
3. **Cascade info**: Get related data before deletion

💡 *AI Prompt:* "How does RETURNING improve efficiency compared to separate SELECT queries?"
