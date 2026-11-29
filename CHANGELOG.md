# 更新日志

<details>
<summary>可以修改已有表的计算公式</summary>

例如把订单金额改成按九折计算。用公式保存的旧金额会重新计算。如果取消存储列的公式，已有金额会保留，以后可以手工填写。

2026-11-29 · [SQL 示例](docs/MANUAL.md#replace-order-formula) · [测试结果](docs/test-report.md#replace-generation-expression) · [性能报告](docs/performance-report-2026-10-30.md#replace-generation-expression-cost)

</details>

<details>
<summary>算式写错列名，建表时就会报错</summary>

例如用单价乘数量自动算出订单金额。把数量的列名拼错时，建表或加列会直接指出找不到这一列。

2026-11-29 · [SQL 示例](docs/MANUAL.md#order-formula) · [测试结果](docs/test-report.md#generated-formula-checks) · [性能报告](docs/performance-report-2026-10-30.md#generated-formula-cost)

</details>

<details>
<summary>工时表里的分钟数，默认在读取时换算</summary>

新建工时表时，可以只填小时数，读取分钟数时再自动换算。要在写入时算好并保存，在列定义末尾加上 `STORED`。已有表沿用建表时的设置。

2026-11-29 · [SQL 示例](docs/MANUAL.md#generated-minutes) · [测试结果](docs/test-report.md#generated-kind) · [性能报告](docs/performance-report-2026-10-30.md#generated-kind-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
