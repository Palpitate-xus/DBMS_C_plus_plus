# 更新日志

<details>
<summary>客户端用二进制发送“已发货”时，可以正常写入了</summary>

有些 PostgreSQL 客户端会用二进制发送订单状态。以前写入“已发货”会收到“不支持参数类型”的错误。现在能正常写入，拼错的状态会在执行写入前报错。

2026-11-29 · [客户端示例](docs/MANUAL.md#send-order-status) · [测试结果](docs/test-report.md#send-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#send-order-status-cost-20261129)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
