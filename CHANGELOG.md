# 更新日志

<details>
<summary>订单可以按发货流程排序了</summary>

把订单状态依次定义为“待发货、已发货、已签收”，查询就能按这个顺序列出订单。以前有些表一加排序就会报错。

2026-11-29 · [查询示例](docs/MANUAL.md#sort-order-status) · [测试结果](docs/test-report.md#sort-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#sort-order-status-cost-20261129)

</details>

<details>
<summary>修好了部分客户端写不进订单状态的问题</summary>

有些客户端以前保存“已发货”会提示“不支持参数类型”。现在用这些客户端也能保存，拼错状态时仍会收到错误提示。

2026-11-29 · [客户端示例](docs/MANUAL.md#send-order-status) · [测试结果](docs/test-report.md#send-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#send-order-status-cost-20261129)

</details>

<details>
<summary>订单没填发货状态时，可以显示计划状态</summary>

例如，一笔订单只填了计划状态“待发货”，另一笔填了实际状态“已发货”。现在一条查询就能分别显示这两个状态。

2026-11-29 · [查询示例](docs/MANUAL.md#fallback-order-status) · [测试结果](docs/test-report.md#fallback-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#fallback-order-status-cost-20261129)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
