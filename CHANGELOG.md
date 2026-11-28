# 更新日志

<details>
<summary>合计 2,048 行整数，耗时约减半</summary>

用 `SUM` 把一列整数加起来，本机两轮磁盘测试中，合计 2,048 行从 29–37 毫秒缩短到 15–17 毫秒。

2026-11-28 · [用 SQL 合计订单数量](docs/MANUAL.md#sum-integer-quantities) · [测试结果](docs/test-report.md#integer-sum-20261128) · [性能报告](docs/performance-report-2026-10-30.md#integer-sum-cost-20261128)

</details>

<details>
<summary>把订单总数设为默认值，建表时会报错</summary>

订单数量可以默认填 1。要统计一共有多少笔订单，建表后用 `SELECT COUNT(*) FROM orders`。

2026-11-28 · [SQL 示例](docs/MANUAL.md#default-function-scope) · [测试结果](docs/test-report.md#default-functions-20261128) · [实际耗时](docs/performance-report-2026-10-30.md#default-function-cost-20261128)

</details>

<details>
<summary>给表加列时，跳过已有的列更快了</summary>

用 `ADD COLUMN IF NOT EXISTS` 添加已有的列，会保留它原来的默认值。本机两轮磁盘测试中，跳过这一列从 61–93 毫秒缩短到 7–12 毫秒。

2026-11-28 · [SQL 示例](docs/MANUAL.md#skip-existing-column) · [性能报告](docs/performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
