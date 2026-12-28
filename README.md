# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>加快没有索引的整数查询 · 2026-12-28</summary>

从 12,000 行中查找 4 个编号，用 <code>IN</code> 查询的耗时从 1620.3 毫秒降到 10.4 毫秒。遇到整数大于 1 又小于 2 这样的条件，数据库可以直接返回空结果。

[查询示例](docs/MANUAL.md#heap-ranges-20261228) · [测试结果](docs/test-report.md#heap-ranges-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#heap-ranges-20261228)

</details>

<details>
<summary>查询内置类型之间的转换规则 · 2026-12-28</summary>

现在可以通过 <code>pg_cast</code> 查看 235 条内置规则，例如整数转成大整数是否需要显式转换。旧数据库首次打开时会自动补上这张系统表。用 <code>EXPLAIN ANALYZE</code> 可以查看查询读取了多少条规则，最后返回了多少行。

[查询示例](docs/MANUAL.md#cast-catalog-20261228) · [查看执行计划](docs/MANUAL.md#cast-plan-20261228) · [测试结果](docs/test-report.md#cast-plan-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#cast-plan-20261228)

</details>

<details>
<summary>加快把整数转成文本的查询 · 2026-12-28</summary>

把 2,400 行库存数量转成文本并按编号返回，查询时间从 249.7 毫秒降到 90.9 毫秒。每次执行先确定转换目标，仍逐行检查数据是否符合约束。

[查看示例](docs/MANUAL.md#cast-input-20261228) · [测试结果](docs/test-report.md#cast-input-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#cast-input-20261228)

</details>

[更新详情与历史](CHANGELOG.md)
