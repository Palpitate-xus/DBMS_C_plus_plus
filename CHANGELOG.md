# 更新日志

<details>
<summary>查一批商品的补货量时少做重复准备 · 2026-12-12</summary>

按编号查找时，符合条件的查询可以直接读补货表。

[测试结果](docs/test-report.md#correlated-select-setup-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#correlated-select-setup-cost-20261212)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
