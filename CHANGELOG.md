# 更新日志

<details>
<summary>删订单或改订单编号，不再检查无关的表</summary>

删除订单或更改它的编号时，数据库会跳过无关的表。订单明细等引用了原编号的表，仍按你设定的规则处理。

2026-12-01 · [测试结果](docs/test-report.md#incoming-foreign-key-tables-20261201) · [速度对比](docs/performance-report-2026-10-30.md#incoming-foreign-key-tables-cost-20261201)

</details>

<details>
<summary>删除订单时，能分清没填备注和写了「NULL」</summary>

如果你设置了从订单总表删除时只记下没填备注的订单，那么备注里写了 `NULL` 四个字母的订单不会被记下来。

2026-12-01 · [操作示例](docs/MANUAL.md#log-deleted-orders-without-notes) · [测试结果](docs/test-report.md#inherited-delete-trigger-when-20261201) · [耗时对照](docs/performance-report-2026-10-30.md#inherited-delete-trigger-when-cost-20261201)

</details>

<details>
<summary>批量清理旧记录时，可以少写日志</summary>

例如，清理一批旧订单时，如果这些订单存放在一起，数据库可以把多次删除合在一笔日志里记。没提交的删除可以撤销，已提交的删除在重启后仍然有效。

2026-12-01 · [故障和重启测试](docs/test-report.md#heap-delete-page-batch-20261201) · [日志量和耗时](docs/performance-report-2026-10-30.md#heap-delete-page-batch-cost-20261201)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
