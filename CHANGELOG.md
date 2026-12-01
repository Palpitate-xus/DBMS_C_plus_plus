# 更新日志

<details>
<summary>删除记录或改编号时，少检查无关的表</summary>

例如，删除订单时，数据库可以跳过与订单无关的表。订单明细等确实引用了这笔订单的表，仍按原来设定的规则处理。

2026-12-01 · [测试结果](docs/test-report.md#incoming-foreign-key-tables-20261201) · [耗时和目录访问次数](docs/performance-report-2026-10-30.md#incoming-foreign-key-tables-cost-20261201)

</details>

<details>
<summary>删除记录时，触发器能分清空值和文字</summary>

例如，从订单总表删除记录时，可以只为没填备注的订单留下记录。备注里写了 `NULL` 的订单不会被当成没填备注。

2026-12-01 · [操作示例](docs/MANUAL.md#log-deleted-orders-without-notes) · [测试结果](docs/test-report.md#inherited-delete-trigger-when-20261201) · [耗时对照](docs/performance-report-2026-10-30.md#inherited-delete-trigger-when-cost-20261201)

</details>

<details>
<summary>批量删除旧记录时，少写日志</summary>

例如，清理一批旧订单时，如果这些订单存放在一起，数据库可以把多次删除合记一笔。没提交的删除可以撤销，已提交的删除在重启后仍然有效。

2026-12-01 · [故障和重启测试](docs/test-report.md#heap-delete-page-batch-20261201) · [日志量和耗时](docs/performance-report-2026-10-30.md#heap-delete-page-batch-cost-20261201)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
