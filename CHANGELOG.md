# 更新日志

<details>
<summary>更快查出一批订单中最早和最晚的状态</summary>

订单状态按“排队、处理中、完成”这样的先后顺序比较。在 512 笔订单、48 种状态的本机测试中，一次查出最早和最晚的状态，从约 80 毫秒缩短到约 12 毫秒。

2026-11-29 · [查询示例](docs/MANUAL.md#delivery-stage-order) · [测试结果](docs/test-report.md#delivery-stage-order-20261129) · [性能报告](docs/performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

</details>

<details>
<summary>查最小和最大的订单号，只需读两笔订单</summary>

在 4,096 笔订单的测试中，旧版要读完全部订单。新版沿着按订单号排列的索引，各读一端就能找到两个号码。

2026-11-28 · [查询示例](docs/MANUAL.md#order-number-range) · [测试结果](docs/test-report.md#order-number-range-20261128) · [性能报告](docs/performance-report-2026-10-30.md#order-number-range-cost-20261128)

</details>

<details>
<summary>修正了平均价被算成 0 元的问题</summary>

三笔订单分别是 2 元、2 元和 10 元。按价格从高到低排列，每种价格只算一次，平均价应是 6 元。旧版在这种查询里会返回 0 元。

2026-11-28 · [查询示例](docs/MANUAL.md#ordered-prices) · [测试结果](docs/test-report.md#ordered-prices-20261128) · [性能报告](docs/performance-report-2026-10-30.md#ordered-prices-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
