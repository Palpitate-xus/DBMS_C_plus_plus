# 更新日志

<details>
<summary>同时改库存时，会按最新数量重新判断</summary>

一笔库存修改在等待另一笔提交后，会用提交后的库存重新检查要更新、删除还是跳过。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-lock-recheck-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-lock-recheck-cost-20261128)

</details>

<details>
<summary>同步库存时，可以查出数量和备注再更新</summary>

例如从补货表查出同一件商品的数量和备注，一起写回库存表。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-assignment-query-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

</details>

<details>
<summary>同步库存时，可以一次改好几列</summary>

例如把当前库存和预留库存的数量互换，两项都会读取修改前的数量。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-row-assignment-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
