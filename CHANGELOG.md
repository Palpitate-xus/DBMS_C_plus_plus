# 更新日志

<details>
<summary>按处理顺序查订单状态更快了</summary>

512 笔订单中出现了 48 种状态。按处理顺序把状态倒过来排，每种只算一次，取出走得最远的一步。两轮本机磁盘测试都从约 1.1 秒缩短到约 12 毫秒。

2026-11-29 · [查询示例](docs/MANUAL.md#delivery-stage-order) · [测试结果](docs/test-report.md#delivery-stage-order-20261129) · [性能报告](docs/performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

</details>

<details>
<summary>查最小和最大的订单号更快了</summary>

在 4,096 笔订单的测试中，旧版要逐笔查看订单号，新版只读两笔就能找出最小号和最大号。

2026-11-28 · [查询示例](docs/MANUAL.md#order-number-range) · [测试结果](docs/test-report.md#order-number-range-20261128) · [性能报告](docs/performance-report-2026-10-30.md#order-number-range-cost-20261128)

</details>

<details>
<summary>修正了按价格从高到低求平均时的错误</summary>

三笔订单的价格是 2 元、2 元和 10 元。每种价格只算一次，从高到低求平均，现在得到 6 元。旧版会算成 0。

2026-11-28 · [查询示例](docs/MANUAL.md#ordered-prices) · [测试结果](docs/test-report.md#ordered-prices-20261128) · [性能报告](docs/performance-report-2026-10-30.md#ordered-prices-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
