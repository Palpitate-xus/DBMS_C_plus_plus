# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>更快地筛选文本和统计长度 · 2026-12-28</summary>

在 12,000 行里统计“青木”出现的次数，用时从 12.0 毫秒降到 5.5 毫秒。一起计算字符数、字节数和平均长度时，同一行的文本只需读取一次。整数求和和读取全部长文本字节数的用时有所增加。

[查询示例](docs/MANUAL.md#text-batch-20261228) · [测试结果](docs/test-report.md#text-batch-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#text-batch-20261228)

</details>

<details>
<summary>查找少量记录时减少数据复制 · 2026-12-28</summary>

从 12,000 行中按编号筛出 4 行，耗时从 11.2 毫秒降至 5.5 毫秒。现在还能在查询计划里看到读取的页数，以及有多少行在复制前就被排除了。

[查询示例](docs/MANUAL.md#page-filter-20261228) · [测试结果](docs/test-report.md#page-filter-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#page-filter-20261228)

</details>

<details>
<summary>加快按多个条件筛选后再排序的查询 · 2026-12-28</summary>

在 12,000 行中同时按名称和编号筛选，再按两列排序，耗时从 178.8 毫秒降到 12.8 毫秒。如果能确认每组条件都无法成立，数据库可以直接返回空结果。

[查询示例](docs/MANUAL.md#boolean-filter-20261228) · [测试结果](docs/test-report.md#boolean-filter-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#boolean-filter-20261228)

</details>

[更新详情与历史](CHANGELOG.md)
