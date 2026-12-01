# 更新日志

<details>
<summary>批量删除时减少重复读取</summary>

删除多条存放在一起的记录时，数据库可以一起读取它们。如果其他表仍引用这些记录，数据库照常检查。

2026-12-01 · [恢复和外键测试](docs/test-report.md#delete-shared-page-recovery-20261201) · [页面取用次数](docs/performance-report-2026-10-30.md#delete-shared-page-reads-20261201)

</details>

<details>
<summary>批量新增或修改后，可一次记录整批变化</summary>

可以设定数据库在批量新增或修改后，把整批变化写到记录表。比如一次修改多笔订单时，记录修改前后的数量。

如果删除后又把旧订单写入归档表，归档表也能一次记录整批新增。归档失败时，这次删除和已经写入的归档记录都会撤销。

2026-12-01 · [使用示例](docs/MANUAL.md#record-stock-adjustments) · [插入和更新测试](docs/test-report.md#insert-update-trigger-change-sets-20261201) · [自动归档测试](docs/test-report.md#nested-insert-trigger-change-set-20261201)

</details>

<details>
<summary>批量删除后，可一次保存被删记录</summary>

可以设定数据库在批量删除后，把被删记录一起写到归档表。比如归档旧订单时，没填的备注仍是空值，实际填了 `NULL` 字样的备注也会原样保留。

2026-12-01 · [使用示例](docs/MANUAL.md#archive-deleted-orders) · [测试结果](docs/test-report.md#trigger-change-sets-20261201) · [耗时对照](docs/performance-report-2026-10-30.md#delete-trigger-change-set-cost-20261201)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
