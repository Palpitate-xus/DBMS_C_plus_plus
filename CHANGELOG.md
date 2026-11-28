# 更新日志

<details>
<summary>512 列都用固定默认值，写一行从约 0.36 秒降到 0.03 秒</summary>

在本机磁盘上，每列的默认值都是 7。两轮测试中，旧版写一行用了 353 到 382 毫秒，新版都用了约 29 毫秒。只有一列时，两版耗时接近。

2026-11-28 · [使用示例](docs/MANUAL.md#literal-column-defaults) · [测试报告](docs/test-report.md#literal-default-rows-20261128) · [性能报告](docs/performance-report-2026-10-30.md#literal-default-cost-20261128)

</details>

<details>
<summary>删掉最后一列后，仍能插入和删除记录</summary>

比如一张表原来有两行。删掉最后一列，再插入一行，查到的总数就是三行。也可以在事务里删除这些行，再用回滚把它们恢复。

2026-11-28 · [使用示例](docs/MANUAL.md#zero-column-writes) · [测试报告](docs/test-report.md#zero-column-writes-20261128) · [性能报告](docs/performance-report-2026-10-30.md#zero-column-write-cost-20261128)

</details>

<details>
<summary>删掉一列后，其他列的编号不变</summary>

比如订单表有三列。删掉第 2 列“备注”后，“金额”的编号仍是 3。再加回“备注”，它的编号是 4。

2026-11-28 · [SQL 示例](docs/MANUAL.md#dropped-column-numbers) · [测试报告](docs/test-report.md#dropped-columns-20261128) · [性能报告](docs/performance-report-2026-10-30.md#dropped-columns-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
