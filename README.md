# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>按主键范围查询时少读数据 · 2026-12-27</summary>

在一万行表中按整数主键取连续十行，不写 LIMIT 也能使用索引。本机复测耗时从 37.58 降到 7.35 毫秒。一次返回 9,000 行时慢了 6.6%。

[用法](docs/MANUAL.md#plain-key-ranges-20261227) · [测试结果](docs/test-report.md#plain-key-ranges-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#plain-key-ranges-20261227)

</details>

<details>
<summary>减少查询和分配角色时的重复工作 · 2026-12-27</summary>

表和列的定义没有变化时，数据库可以直接复用读过的定义。实测在一万行表里按主键查一行，耗时从 4.30 降到 3.28 毫秒。给一人分配角色从 11.49 降到 6.11 毫秒。

[耗时对比](docs/performance-report-2026-10-30.md#catalog-reuse-20261227) · [正确性测试](docs/test-report.md#catalog-reuse-20261227)

</details>

<details>
<summary>一次给多人分配或撤销角色 · 2026-12-27</summary>

现在可以用一条命令给多位同事分配多个角色。如果名单里有不存在的用户，整条命令都不会生效。还修复了回滚后仍保留新角色的问题。

[用法](docs/MANUAL.md#role-batches-20261227) · [测试结果](docs/test-report.md#role-batches-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#role-batches-20261227)

</details>

[更新详情与历史](CHANGELOG.md)
