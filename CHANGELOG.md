# 更新日志

<details>
<summary>可以从一张表里抽取部分数据 · 2026-12-12</summary>

可以按数据页抽样，跳过整页未抽中的数据，也可以逐行抽样。设定相同的种子后，在表没有变化时可以反复查询同一批样本。

[用法](docs/MANUAL.md#table-sample) · [测试结果](docs/test-report.md#table-sample-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#table-sample-cost-20261212)

</details>

<details>
<summary>从列很多的表里取几列更快了 · 2026-12-12</summary>

数据库会在开始读表时记下所需列的位置，减少逐行读取时的重复工作。从一张有 48 个文本列的表里读取其中 4 列，测试中的耗时中位数下降了约 35% 至 45%。

[测试结果](docs/test-report.md#bound-row-projection-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

</details>

<details>
<summary>修复了按商品统计销售额时可能算成零的问题 · 2026-12-12</summary>

查询可以先算出每笔订单的「数量 × 单价」，再分别汇总每种商品的销售额。只使用整数列做统计时，可以跳过同一行里用不到的长备注。

[测试结果](docs/test-report.md#stored-group-projection-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
