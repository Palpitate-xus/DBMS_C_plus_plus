# 更新日志

<details>
<summary>删掉多条订单后，可以一次把它们记下来</summary>

删除订单时，自动记录功能能看到这次删掉的全部订单。这样就能把它们一次存到记录表。原来没填的备注仍是空值，文字 `NULL` 也会原样保留。

2026-12-01 · [使用示例](docs/MANUAL.md#archive-deleted-orders) · [测试结果](docs/test-report.md#trigger-change-sets-20261201)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
