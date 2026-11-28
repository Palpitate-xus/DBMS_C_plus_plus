# 更新日志

<details>
<summary>同时修改同一件商品时，会核对最新库存</summary>

如果一次库存同步要等另一笔修改提交，就会按提交后的库存决定是更新、删除还是跳过这条记录。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-lock-recheck-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-lock-recheck-cost-20261128)

</details>

<details>
<summary>可以从另一张表取值，一次更新多列</summary>

例如从补货单查到商品的数量和备注，就能一起写进库存表。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-assignment-query-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

</details>

<details>
<summary>交换两列的值只需写一次更新</summary>

例如把可用库存和预留库存的数量互换，两列都会使用对方原来的数量。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-row-assignment-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
