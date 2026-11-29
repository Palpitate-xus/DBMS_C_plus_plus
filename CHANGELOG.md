# 更新日志

<details>
<summary>工时表里的分钟数，默认在读取时换算</summary>

新建工时表时，可以只填小时数，读取分钟数时再自动换算。要在写入时算好并保存，在列定义末尾加上 `STORED`。已有表沿用建表时的设置。

2026-11-29 · [SQL 示例](docs/MANUAL.md#generated-minutes) · [测试结果](docs/test-report.md#generated-kind) · [性能报告](docs/performance-report-2026-10-30.md#generated-kind-cost)

</details>

<details>
<summary>没填工时的班次可以排在最后</summary>

列出每个部门的班次时，现在可以把没填工时的放在最后。两个班次工时相同，还可以按编号排序。

2026-11-29 · [SQL 示例](docs/MANUAL.md#department-shifts) · [测试结果](docs/test-report.md#shift-order-range) · [性能报告](docs/performance-report-2026-10-30.md#shift-order-range-cost)

</details>

<details>
<summary>修复工时报表漏算班次的问题</summary>

一个班次填了 2 小时，换算成分钟就是 120。以前统计超过 60 分钟的班次时可能漏掉这一班，现在会计入所在部门。

2026-11-29 · [SQL 示例](docs/MANUAL.md#department-filter) · [测试结果](docs/test-report.md#group-filter-values) · [性能报告](docs/performance-report-2026-10-30.md#group-filter-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
