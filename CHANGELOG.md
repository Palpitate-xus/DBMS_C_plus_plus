# 更新日志

<details>
<summary>加快按多个条件筛选后再排序的查询 · 2026-12-28</summary>

在 12,000 行中同时按名称和编号筛选，再按两列排序，耗时从 178.8 毫秒降到 12.8 毫秒。如果能确认每组条件都无法成立，数据库可以直接返回空结果。

[查询示例](docs/MANUAL.md#boolean-filter-20261228) · [测试结果](docs/test-report.md#boolean-filter-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#boolean-filter-20261228)

</details>

<details>
<summary>加快带排序的 OR 查询和文本查找 · 2026-12-28</summary>

修复了按第二列排序时可能把 -1 排在 -2 前面的问题。在 12,000 行中查找最前面两个编号和最后一个编号，按编号排序，扫描次数从 3 次降到 1 次，用时从 272.1 毫秒降到 10.4 毫秒。查找一个不存在的文本值，用时从 148.3 毫秒降到 10.0 毫秒。

[查询示例](docs/MANUAL.md#or-text-20261228) · [测试结果](docs/test-report.md#or-text-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#or-text-20261228)

</details>

<details>
<summary>加快没有索引的整数查询 · 2026-12-28</summary>

从 12,000 行中查找 4 个编号，用 <code>IN</code> 查询的耗时从 1620.3 毫秒降到 10.4 毫秒。遇到整数大于 1 又小于 2 这样的条件，数据库可以直接返回空结果。

[查询示例](docs/MANUAL.md#heap-ranges-20261228) · [测试结果](docs/test-report.md#heap-ranges-20261228) · [耗时对比](docs/performance-report-2026-10-30.md#heap-ranges-20261228)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
