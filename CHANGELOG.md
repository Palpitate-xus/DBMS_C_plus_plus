# 更新日志

<details>
<summary>汇总班次编号时，可以把工时未填的班次排在最后</summary>

列出每个部门的班次编号时，可以先按工时排序，把没填工时的班次放在最后，再按编号排列工时相同的班次。以前这样写会报错。

2026-11-29 · [SQL 示例](docs/MANUAL.md#department-shifts) · [测试结果](docs/test-report.md#shift-order-range) · [性能报告](docs/performance-report-2026-10-30.md#shift-order-range-cost)

</details>

<details>
<summary>修复按工时筛选时漏算记录的问题</summary>

过去，按自动换算的分钟数筛选时，报表可能把 2 小时的记录漏掉。现在统计超过 60 分钟的记录，这一条也会计入所在部门。

2026-11-29 · [SQL 示例](docs/MANUAL.md#department-filter) · [测试结果](docs/test-report.md#group-filter-values) · [性能报告](docs/performance-report-2026-10-30.md#group-filter-cost)

</details>

<details>
<summary>按部门合计工时，能区分零工时和未填工时</summary>

一个部门填了 0 小时，合计就是 0 分钟。如果整个部门都没填，合计结果会留空。

2026-11-29 · [SQL 示例](docs/MANUAL.md#department-minutes) · [测试结果](docs/test-report.md#grouped-input-read) · [性能报告](docs/performance-report-2026-10-30.md#grouped-input-read-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
