# 目录

* [rhosocial-activerecord PostgreSQL 后端文档](README.md)

## 简介

* [概述](introduction/README.md)
* [与核心库的关系](introduction/relationship.md)
* [支持的版本](introduction/supported_versions.md)

## 安装与配置

* [安装与配置概述](installation_and_configuration/README.md)
* [安装指南](installation_and_configuration/installation.md)
* [连接配置](installation_and_configuration/configuration.md)
* [SSL/TLS 配置](installation_and_configuration/ssl.md)
* [连接管理](installation_and_configuration/pool.md)
* [客户端编码](installation_and_configuration/encoding.md)
* [???](installation_and_configuration/backend_group.md)

## 插件

* [插件概述](plugins/README.md)
* [hstore](plugins/hstore.md)
* [pg_trgm](plugins/pg_trgm.md)
* [pgvector](plugins/pgvector.md)
* [PostGIS](plugins/postgis.md)
* [pg_hint_plan](plugins/pg_hint_plan.md)
* [pg_jsonschema](plugins/pg_jsonschema.md)
* [PGroonga](plugins/pgroonga.md)
* [TimescaleDB](plugins/timescaledb.md)
* [unaccent](plugins/unaccent.md)
* [amcheck](amcheck.md)
* [pageinspect](pageinspect.md)
* [pg_logicalinspect](pg_logicalinspect.md)
* [pgstattuple](pgstattuple.md)

## PostgreSQL 专有特性

* [PostgreSQL 专有特性概述](postgres_specific_features/README.md)
* [PostgreSQL 专有字段类型](postgres_specific_features/field_types.md)
* [PostgreSQL 方言表达式](postgres_specific_features/dialect.md)
* [高级索引](postgres_specific_features/indexing.md)
* [RETURNING 子句](postgres_specific_features/returning.md)
* [EXPLAIN 支持](postgres_specific_features/explain.md)
* [内省](postgres_specific_features/introspection.md)
* [分区](postgres_specific_features/partition.md)
* [属性图查询](postgres_specific_features/property_graph_query.md)
* [协议支持](postgres_specific_features/protocol_support.md)

## DDL 操作

* [DDL 概述](ddl/README.md)
* [物化视图](ddl/materialized_view.md)
* [DDL 示例](../examples/chapter_04_ddl/ddl.py)

## 迁移

* [迁移概述](migration/README.md)
* [迁移示例](../examples/migration/README.md)

## 事务支持

* [事务支持概述](transaction_support/README.md)
* [事务隔离级别](transaction_support/isolation_level.md)
* [Savepoint 支持](transaction_support/savepoint.md)
* [DEFERRABLE 模式](transaction_support/deferrable.md)
* [死锁处理](transaction_support/deadlock.md)

## 类型适配

* [类型适配概述](type_adapters/README.md)
* [PostgreSQL 到 Python 类型映射](type_adapters/mapping.md)
* [自定义类型适配器](type_adapters/custom.md)
* [时区处理](type_adapters/timezone.md)
* [数组类型处理](type_adapters/arrays.md)
* [数组比较](type_adapters/array_comparison.md)

## 命令行

* [CLI 用法](cli/README.md)
* [命令行：查看方言支持情况](cli.md)

## 测试

* [测试概述](testing/README.md)
* [测试配置](testing/configuration.md)
* [使用测试套件测试](https://github.com/rhosocial/python-activerecord-testsuite/blob/main/docs/en_US/README.md)
* [本地 PostgreSQL 测试](testing/local.md)

## 故障排查

* [故障排查概述](troubleshooting/README.md)
* [常见连接错误](troubleshooting/connection.md)
* [性能问题](troubleshooting/performance.md)

## 场景

* [场景概述](scenarios/README.md)
* [并行 Worker 处理](scenarios/parallel_workers.md)

## Worker 隔离实验

* [Worker 连接隔离](../examples/chapter_05_worker_isolation/README.md)
