# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>修复自定义排序规则下的文本顺序 · 2026-12-27</summary>

列指定了英文排序规则时，按列排序曾把大写字母都放在小写字母前面。现在会按列的规则排序。显式指定同一规则的 1,800 行查询，耗时减少 93.3%。

[查看示例](docs/MANUAL.md#text-order-20261227) · [测试结果](docs/test-report.md#text-order-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#text-order-20261227)

</details>

<details>
<summary>按多列排序时减少重复存储 · 2026-12-27</summary>

按数量和编号排序时，数据库能直接用结果里的值排序。本机查询 9,000 行并返回这两列，耗时减少 28.9%。跳过 20 行、只取 50 行时，耗时减少 21.3%。

[试一下](docs/MANUAL.md#sort-slots-20261227) · [测试结果](docs/test-report.md#sort-slots-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#sort-slots-20261227)

</details>

<details>
<summary>只查一列并按它排序时更快 · 2026-12-27</summary>

查询只返回编号并按编号排序时，数据库只需保存一份编号。本机取 9,000 行，升序耗时减少 15.5%，降序减少 20.9%。按两列排序的对照查询慢了 3.7%。

[查看示例](docs/MANUAL.md#datum-sort-20261227) · [测试结果](docs/test-report.md#datum-sort-20261227) · [耗时对比](docs/performance-report-2026-10-30.md#datum-sort-20261227)

</details>

[更新详情与历史](CHANGELOG.md)
