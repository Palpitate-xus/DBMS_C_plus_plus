# 更新日志

<details>
<summary>内存不够也能给各地区的统计结果排序</summary>

把分表里的订单放在一起统计时，如果排序用的内存不够，数据库会把部分结果暂存到磁盘。只看一小页而且内存够用时，排序不需要写临时文件。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-group-sort-work-mem) · [测试结果](docs/test-report.md#inherited-group-spill-dec01) · [内存和耗时](docs/performance-report-2026-10-30.md#inherited-group-spill-cost)

</details>

<details>
<summary>各地区的订单统计可以排在总计前面</summary>

没填地区的订单可以单独列出，也会计入总数。按页查看时，整份结果仍然先列各地区的统计，最后列总计。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-order-rollups) · [测试结果](docs/test-report.md#inherited-rollup-order-dec01) · [排序测试](docs/performance-report-2026-10-30.md#inherited-rollup-page-cost)

</details>

<details>
<summary>每个地区可以用不同的最低订单数</summary>

查询可以从另一张表读取各地区的要求。比如两个地区各有两笔订单，要求至少两笔的会显示，要求至少三笔的不会显示。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-group-thresholds) · [测试结果](docs/test-report.md#inherited-having-subqueries-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#inherited-having-subquery-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
