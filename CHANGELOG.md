# 更新日志

<details>
<summary>把 IP 地址转成文字时，会保留斜杠后面的数字</summary>

例如，直接查地址列会看到 `192.0.2.7`。把它转成文字用于导出时，现在会得到完整的 `192.0.2.7/32`。IPv6 地址也会保留前缀长度。

2026-11-29 · [查询示例](docs/MANUAL.md#network-address-text) · [测试结果](docs/test-report.md#network-address-text-20261129) · [性能报告](docs/performance-report-2026-10-30.md#network-address-text-cost-20261129)

</details>

<details>
<summary>用大于号倒序查订单，现在能排对了</summary>

用大于号指定倒序时，以前有些查询仍把最小的订单号排在前面。现在从最大的编号往回查，在 1,536 笔订单的测试中，取前 12 笔就只读了 12 笔。

2026-11-29 · [查询示例](docs/MANUAL.md#reverse-order-status) · [测试结果](docs/test-report.md#reverse-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#reverse-order-status-cost-20261129)

</details>

<details>
<summary>订单可以按发货流程排序了</summary>

把订单状态依次定义为“待发货、已发货、已签收”，查询就能按这个顺序列出订单。以前有些表一加排序就会报错。

2026-11-29 · [查询示例](docs/MANUAL.md#sort-order-status) · [测试结果](docs/test-report.md#sort-order-status-20261129) · [性能报告](docs/performance-report-2026-10-30.md#sort-order-status-cost-20261129)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
