# 更新日志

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

<details>
<summary>同步库存时，可以恢复默认数量</summary>

可以把已有商品的库存数量改回表里设好的默认值，省去在同步命令里再写一遍数量。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-update-default-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-update-default-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
