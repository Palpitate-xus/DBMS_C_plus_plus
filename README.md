# DBMS C++

一个用 C++ 编写的关系数据库，可以用 PostgreSQL 的 `psql` 客户端连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>合并返回结果时，按编号查表更快 · 2026-12-12</summary>

例如，合并库存后按商品编号查名称。一次返回 64 条结果的测试中，查询表从完整扫描 64 遍变成读取 64 条匹配记录。[查看测试](docs/test-report.md#merge-returning-index-20261212)

</details>

<details>
<summary>合并可以在返回结果时查询另一张表 · 2026-12-12</summary>

例如，合并库存记录时，可以按商品编号查到商品名称，并把它和修改结果一起返回。[查看测试](docs/test-report.md#merge-returning-subquery-20261212)

</details>

<details>
<summary>合并结果可以把操作名称和数据拼在一起 · 2026-12-12</summary>

合并可以返回像 `update:11` 这样的值，把操作名称和修改后的数值放在一起。[查看测试](docs/test-report.md#merge-action-expression-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
