# 更新日志

<details>
<summary>删一批记录时，少重复读同一处数据</summary>

清理一批旧订单时，如果它们存放在一起，数据库可以把这些记录一次取出。有引用订单的明细表时，仍按原来的规则检查。

2026-12-01 · [恢复和外键测试](docs/test-report.md#delete-shared-page-recovery-20261201) · [页面取用次数](docs/performance-report-2026-10-30.md#delete-shared-page-reads-20261201)

</details>

<details>
<summary>添加或改动一批订单后，可以一起记下来</summary>

一次添加或更新多条订单时，自动记录功能可以拿到这批订单。比如修改商品数量时，可以把修改前后的数量存到同一张记录表。

删除后自动归档时，归档表也能一次处理整批订单。归档报错时，这次删除和已写入的归档记录都会撤销。

2026-12-01 · [使用示例](docs/MANUAL.md#record-stock-adjustments) · [插入和更新测试](docs/test-report.md#insert-update-trigger-change-sets-20261201) · [自动归档测试](docs/test-report.md#nested-insert-trigger-change-set-20261201)

</details>

<details>
<summary>删掉多条订单后，可以一次把它们记下来</summary>

删除订单时，自动记录功能能看到这次删掉的全部订单。这样就能把它们一次存到记录表。原来没填的备注仍是空值，文字 `NULL` 也会原样保留。

2026-12-01 · [使用示例](docs/MANUAL.md#archive-deleted-orders) · [测试结果](docs/test-report.md#trigger-change-sets-20261201) · [耗时对照](docs/performance-report-2026-10-30.md#delete-trigger-change-set-cost-20261201)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
