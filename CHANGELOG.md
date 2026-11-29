# 更新日志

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

<details>
<summary>列名里有加号，也能正确分组</summary>

如果工时表有一列叫“早班+晚班”，现在可以按这列的值统计班次数。以前数据库有时会把列名里的加号当成加法。

2026-11-29 · [SQL 示例](docs/MANUAL.md#shift-hour-groups) · [测试结果](docs/test-report.md#grouped-column-identities) · [性能报告](docs/performance-report-2026-10-30.md#grouped-column-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
