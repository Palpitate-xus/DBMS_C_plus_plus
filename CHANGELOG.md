# 更新日志

<details>
<summary>抽查订单时，可以跳过无关备注 · 2026-12-12</summary>

抽取一批订单后，如果只按订单编号筛选、计数或排序，数据库可以跳过长备注。

[测试结果](docs/test-report.md#sampled-filter-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#sampled-filter-cost-20261212)

</details>

<details>
<summary>可以只抽查一部分数据 · 2026-12-12</summary>

例如，可以抽取约 5% 的订单做初步分析。表没变时，填入同一个数字可以再抽到同一批记录。

[用法](docs/MANUAL.md#table-sample) · [测试结果](docs/test-report.md#table-sample-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#table-sample-cost-20261212)

</details>

<details>
<summary>从列很多的表里查几列更快了 · 2026-12-12</summary>

测试中，从一张有 48 个文本列的表里查询 4 列，查询耗时的中位数下降了约 35% 至 45%。

[测试结果](docs/test-report.md#bound-row-projection-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
