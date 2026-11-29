# 更新日志

<details>
<summary>列名里有加号，也能按这一列统计工时</summary>

如果导入的报表有一列叫“早班+晚班”，现在可以把这一列和自己算出的合计放在一起核对。以前数据库有时会把列名里的加号当成加法，算错班次数。

2026-11-29 · [SQL 示例](docs/MANUAL.md#shift-hour-groups) · [测试结果](docs/test-report.md#grouped-column-identities) · [性能报告](docs/performance-report-2026-10-30.md#grouped-column-cost)

</details>

<details>
<summary>按部门汇总时，除以零会提示错误</summary>

按每小时完成的件数给记录排序时，如果工时为零，查询会报错。以前分组汇总时可能漏报。先排除零工时记录，就能算出各部门的结果。

2026-11-29 · [SQL 示例](docs/MANUAL.md#department-checks) · [测试结果](docs/test-report.md#grouped-order-checks) · [性能报告](docs/performance-report-2026-10-30.md#grouped-order-cost)

</details>

<details>
<summary>可以只查出有导出权限的账号</summary>

如果应用用数字记录权限，过去查“谁可以导出”可能会列出整张表。现在只返回带有导出标记的账号。

2026-11-29 · [SQL 示例](docs/MANUAL.md#export-access) · [测试结果](docs/test-report.md#integer-bitwise-checks) · [性能报告](docs/performance-report-2026-10-30.md#integer-bitwise-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
