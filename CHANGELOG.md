# 更新日志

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

<details>
<summary>删订单或改订单编号，不再检查无关的表</summary>

删除订单或更改它的编号时，数据库会跳过无关的表。订单明细等引用了原编号的表，仍按你设定的规则处理。

2026-12-01 · [测试结果](docs/test-report.md#incoming-foreign-key-tables-20261201) · [速度对比](docs/performance-report-2026-10-30.md#incoming-foreign-key-tables-cost-20261201)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
