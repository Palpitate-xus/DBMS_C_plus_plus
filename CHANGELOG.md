# 更新日志

<details>
<summary>批量修改时，少查几次索引设置</summary>

修改多条记录时，可以共用一份 Bloom 索引设置。修复了在修改途中用触发器新建索引时，旧值可能残留在索引里的问题。

2026-12-01 · [测试和恢复结果](docs/test-report.md#update-bloom-definition-batch-20261201) · [文件访问次数](docs/performance-report-2026-10-30.md#update-bloom-definition-cost-20261201)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
