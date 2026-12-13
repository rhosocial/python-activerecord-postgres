# RETURNING 子句

PostgreSQL 的 RETURNING 子句返回被修改行的数据。

## INSERT RETURNING

```python
user = User(name="张三", email="zhangsan@example.com")
user.save()

# user 对象现在包含所有生成的值
print(user.id)        # 自动生成
print(user.created_at)  # 默认值
```

## UPDATE RETURNING

```python
# 带返回的更新
result = User.query().where(
    User.c.id == 1
).update(name="李四")

# 返回更新的行
```

## DELETE RETURNING

```python
# 带返回的删除
result = User.query().where(
    User.c.id == 1
).delete()

# 返回被删除的行
```

## 写回读取与批量 scope

PostgreSQL 没有 `last_insert_id`，生成键只能由 `INSERT ... RETURNING` 返回，否则
拿不到。方言的 `suggest_dml_returning` 按操作回答，由对应的
`supports_returning_insert/update/delete` 能力探测把关（自 8.2 起三者都可用）：

- INSERT、UPDATE、DELETE 在对应探测为真时回答即时行（`mechanism=IMMEDIATE`、
  `result=ROW`、`columns=ANY`）；
- 单行写入的 `scope=SINGLE`；
- 批量写入的 `scope=PER_ROW`：每个写入行返回一行，因此每个模型都能回填。

没有即时行时回答 `FOLLOW_UP`，而操作决定这次回读发生在何时：

- INSERT **在写入之后**读取：调用方自带键时按 `PRIMARY_KEY` 读取，否则自然键按
  `NATURAL_KEY` 读取；两者都没有时为 `NONE`（无法标识该行）；
- UPDATE **在写入之后**读取：调用方有键时按 `PRIMARY_KEY`，否则按刚执行过的
  `WRITE_PREDICATE` 读取；
- DELETE **在写入之前**读取：按 `PRIMARY_KEY` 或 `WRITE_PREDICATE` 读取 ——
  DELETE 一旦提交该行就不存在了，之后再读什么也找不到。

拒绝同样不是沉默的：`NONE` 会给出理由，并给出能产生结果的
`DMLReturningFallback` 兜底类型 —— 目标是视图时为 `WRITABLE_OBJECT`，8.2 之前的
服务器为 `NEWER_VERSION`，请求未携带任何键时为 `SUPPLY_KEY`；具体措辞仍留在
`reason` 中。

`FOLLOW_UP` 不是一句空话：它携带 `FollowUpReadPlan`，说明 `timing`、
`key_source` 以及是否加行锁。单行回读使用 `SINGLE` scope，并与写入共享同一事务：
回读必须看到写入产生的那一版数据，更弱的保证无法承诺“你写入的那一行”。写入之前的
回读还会加行锁（`lock=ROW`），保证捕获到的行就是 DELETE 要删除的那一行；写入之后的
回读不加锁（`lock=NONE`），因为写入本身会持有该行直到提交。其它机制一律不带该计划。
完整决策流程见核心文档
[DML 写回](https://github.com/rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/dml_returning.md)。

## 使用场景

1. **获取自动生成的 ID**：INSERT 后获取 serial/identity 值
2. **审计变更**：记录实际被修改的值
3. **级联信息**：删除前获取相关数据

💡 *AI 提示词：* "RETURNING 如何相比单独的 SELECT 查询提高效率？"
