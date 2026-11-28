# 更新日志

<details>
<summary>从 2,048 行里挑 17 行求和，只需读取这 17 行</summary>

测试表有 2,048 笔订单，订单编号是整数主键。合计前 17 笔的数量，两轮磁盘测试从约 21–22 毫秒缩短到约 5 毫秒。

2026-11-28 · [SQL 示例](docs/MANUAL.md#aggregate-key-filter) · [测试结果](docs/test-report.md#aggregate-key-filter-20261128) · [性能报告](docs/performance-report-2026-10-30.md#aggregate-key-cost-20261128)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
