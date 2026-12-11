# 更新日志

<details>
<summary>导入新订单时更快确认编号是否已用过 · 2026-12-11</summary>

如果只要求未发货订单的编号不能重复，给这些订单新建或重建索引后，数据库就能更快确认新编号是否可用。

[用法示例](docs/MANUAL.md#partial-unique-integer-probe) · [测试结果](docs/test-report.md#partial-unique-integer-probe-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

</details>

<details>
<summary>再次导入同一笔未发货订单时可以更新原订单 · 2026-12-11</summary>

导入时可以按编号更新已有的未发货订单。同一编号的已发货订单会保留原样。

[用法示例](docs/MANUAL.md#partial-conflict-target) · [测试结果](docs/test-report.md#partial-conflict-target-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

</details>

<details>
<summary>同一编号只允许一笔未发货订单 · 2026-12-11</summary>

可以要求未发货订单的编号不能重复。订单改回未发货时，如果已有同编号的未发货订单，数据库就会拒绝这次修改。

[用法示例](docs/MANUAL.md#unique-partial-index) · [测试结果](docs/test-report.md#unique-partial-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
