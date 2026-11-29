# 更新日志

<details>
<summary>可以修改已有表里的计算公式</summary>

例如，把金额公式改成打九折，已保存的金额也会重新计算。取消公式后，已有金额会保留，以后可以手工填写。

2026-11-29 · [SQL 示例](docs/MANUAL.md#replace-order-formula) · [测试结果](docs/test-report.md#replace-generation-expression) · [性能报告](docs/performance-report-2026-10-30.md#replace-generation-expression-cost)

</details>

<details>
<summary>公式里的列名拼错，建表时就会报错</summary>

例如，用单价乘数量算金额时，如果拼错了数量这一列的名字，建表或加列时就会指出来。

2026-11-29 · [SQL 示例](docs/MANUAL.md#order-formula) · [测试结果](docs/test-report.md#generated-formula-checks) · [性能报告](docs/performance-report-2026-10-30.md#generated-formula-cost)

</details>

<details>
<summary>填小时数，查工时会自动换算成分钟</summary>

新建工时表时，可以设一列用公式换算。填 2 小时，数据库默认在查询时算出 120 分钟。如果希望在写入时就算好并保存分钟数，可以在列定义末尾加上 `STORED`。

2026-11-29 · [SQL 示例](docs/MANUAL.md#generated-minutes) · [测试结果](docs/test-report.md#generated-kind) · [性能报告](docs/performance-report-2026-10-30.md#generated-kind-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
