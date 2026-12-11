# 更新日志

<details>
<summary>大报表算排名时少占内存 · 2026-12-11</summary>

算排名或累计销量时，报表太大就把一部分记录暂存在磁盘，用到时再读回来。

[使用说明](docs/MANUAL.md#window-row-work-mem) · [测试结果](docs/test-report.md#window-row-spill-20261211) · [性能报告](docs/performance-report-2026-10-30.md#window-row-spill-cost-20261211)

</details>

<details>
<summary>算完分类小计就能排名 · 2026-12-11</summary>

一条查询就能先算出每类商品的总销量，再按销量给各类商品排名。被筛掉的类别不参与排名。

[使用说明](docs/MANUAL.md#window-after-grouping) · [测试结果](docs/test-report.md#grouped-window-20261211) · [性能报告](docs/performance-report-2026-10-30.md#grouped-window-cost-20261211)

</details>

<details>
<summary>金额可以边读边算 · 2026-12-11</summary>

如果订单金额用小数保存，报表可以边读边算总额和平均值，不必把每笔金额都留在内存里。把订单和商品连起来查询时也能这样做。要先去掉重复金额时，数据多了可以分批处理。

也修正了零与负小数相加的错误，例如 `0 + (-0.01)` 现在正确得到 `-0.01`。

[使用说明](docs/MANUAL.md#joined-group-numeric-reductions) · [测试结果](docs/test-report.md#prepared-numeric-reductions-20261211) · [性能报告](docs/performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
