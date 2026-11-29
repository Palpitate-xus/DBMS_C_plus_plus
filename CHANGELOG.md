# 更新日志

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

<details>
<summary>用字符编码写入的表情能原样读回</summary>

应用把表情写成字符编码时，数据库能还原原文。例如，保存「雪😀」后，查出来的仍是「雪😀」。编码写错时会收到错误提示。

2026-11-29 · [SQL 示例](docs/MANUAL.md#unicode-order-note) · [测试结果](docs/test-report.md#unicode-escape-checks) · [性能报告](docs/performance-report-2026-10-30.md#unicode-escape-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
