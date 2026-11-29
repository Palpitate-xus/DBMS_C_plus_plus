# 更新日志

<details>
<summary>查询订单时，可以用计划状态补上缺失的发货状态</summary>

一笔订单只填了计划状态，另一笔已经发货。用 `COALESCE` 查询，两笔订单分别显示“待发货”和“已发货”。旧版有时把结果列标成普通文本，现在客户端能识别它是订单状态。

2026-11-29 · [查询示例](docs/MANUAL.md#fallback-order-status) · [测试结果](docs/test-report.md#fallback-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#fallback-order-status-cost-20261129)

</details>

<details>
<summary>把订单状态传给同名函数时，不再误报“找不到函数”</summary>

两个函数都叫 `label`，一个处理必填状态，另一个处理普通状态。现在即使两列都填了“完成”，数据库也会按列的类型调用对应的函数。

2026-11-29 · [查询示例](docs/MANUAL.md#order-status-functions) · [测试结果](docs/test-report.md#order-status-functions-20261129) · [性能报告](docs/performance-report-2026-10-30.md#order-status-functions-cost-20261129)

</details>

<details>
<summary>汇总订单状态时，查最早和最晚的环节更快了</summary>

状态按“排队、处理中、完成”这样的先后顺序排列。在 512 笔订单、48 种状态的本机测试中，一次查出排在最前和最后的状态，耗时从约 80 毫秒降到约 12 毫秒。

2026-11-29 · [查询示例](docs/MANUAL.md#delivery-stage-order) · [测试结果](docs/test-report.md#delivery-stage-order-20261129) · [性能报告](docs/performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
