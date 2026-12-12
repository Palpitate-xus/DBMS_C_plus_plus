# 更新日志

<details>
<summary>批量查补货量时可以按编号直接找到记录 · 2026-12-12</summary>

查一批商品的补货量时，可以按编号找到每笔记录，省去反复读整张补货单。

[测试结果](docs/test-report.md#correlated-select-lookup-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

</details>

<details>
<summary>批量更新库存时查补货量更快 · 2026-12-12</summary>

补货单较大时，按商品编号更新库存会少做许多重复计算。

[测试结果](docs/test-report.md#correlated-primary-lookup-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212)

</details>

<details>
<summary>更新库存时可以从补货单查数量 · 2026-12-12</summary>

按商品编号查到补货数量后，可以在同一条命令里加到现有库存上。

[用法示例](docs/MANUAL.md#merge-with-lookup) · [测试结果](docs/test-report.md#with-merge-assignment-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#with-merge-assignment-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
