# 更新日志

<details>
<summary>一次导入多笔新订单更快 · 2026-12-11</summary>

给未发货订单建好查重索引后，一次导入多笔新订单时，数据库可以用这份索引检查每个新编号。用 SQL 一次写入多笔，或从客户端批量导入，都能受益。

[用法示例](docs/MANUAL.md#partial-unique-batch-inserts) · [测试结果](docs/test-report.md#partial-unique-batch-inserts-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
