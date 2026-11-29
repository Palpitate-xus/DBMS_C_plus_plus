# 更新日志

<details>
<summary>同名函数现在能分清普通订单状态和必填状态</summary>

以前，给函数传入已经填好的订单状态，可能会报“找不到函数”。现在，普通状态和必填状态可以各用一个同名函数。即使传入的值都是“完成”，也能分别显示“普通状态 完成”和“必填状态 完成”。

2026-11-29 · [查询示例](docs/MANUAL.md#order-status-functions) · [测试结果](docs/test-report.md#order-status-functions-20261129) · [性能报告](docs/performance-report-2026-10-30.md#order-status-functions-cost-20261129)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
