# 更新日志

<details>
<summary>按订单号查一笔订单更快了</summary>

按 `item-0017` 这样的订单号查询时，数据库可以只读取匹配的那笔订单。在有 2,048 笔订单的表里，两轮本机磁盘测试从约 28–29 毫秒缩短到约 7 毫秒。

2026-11-28 · [查询示例](docs/MANUAL.md#text-order-code) · [测试结果](docs/test-report.md#text-order-code-20261128) · [性能报告](docs/performance-report-2026-10-30.md#text-order-code-cost-20261128)

</details>

<details>
<summary>按编号合计前 17 笔订单，只需读取这 17 笔</summary>

测试表有 2,048 笔订单，订单编号是整数主键。合计前 17 笔的数量，两轮磁盘测试从约 21–22 毫秒缩短到约 5 毫秒。

2026-11-28 · [SQL 示例](docs/MANUAL.md#aggregate-key-filter) · [测试结果](docs/test-report.md#aggregate-key-filter-20261128) · [性能报告](docs/performance-report-2026-10-30.md#aggregate-key-cost-20261128)

</details>

<details>
<summary>把一列整数加起来，耗时约减半</summary>

用 `SUM` 把一列整数加起来，本机两轮磁盘测试中，合计 2,048 行从 29–37 毫秒缩短到 15–17 毫秒。

2026-11-28 · [用 SQL 合计订单数量](docs/MANUAL.md#sum-integer-quantities) · [测试结果](docs/test-report.md#integer-sum-20261128) · [性能报告](docs/performance-report-2026-10-30.md#integer-sum-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
