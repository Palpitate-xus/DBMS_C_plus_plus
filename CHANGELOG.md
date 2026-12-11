# 更新日志

<details>
<summary>导入新订单时查重更快 · 2026-12-11</summary>

给未发货订单新建或重建按编号查重的索引后，数据库可以直接用索引确认新编号还没用过。

[用法示例](docs/MANUAL.md#partial-unique-integer-probe) · [测试结果](docs/test-report.md#partial-unique-integer-probe-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

</details>

<details>
<summary>重复导入未发货订单时可以更新旧记录 · 2026-12-11</summary>

导入时可以设置成按编号更新已有的未发货订单。同一编号的已发货订单会保留原样。

[用法示例](docs/MANUAL.md#partial-conflict-target) · [测试结果](docs/test-report.md#partial-conflict-target-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

</details>

<details>
<summary>同一编号只允许一笔未发货订单 · 2026-12-11</summary>

可以设置成只检查未发货订单的编号。订单改回未发货时，如果已有一笔同编号的未发货订单，数据库会拒绝这次修改。

[用法示例](docs/MANUAL.md#unique-partial-index) · [测试结果](docs/test-report.md#unique-partial-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
