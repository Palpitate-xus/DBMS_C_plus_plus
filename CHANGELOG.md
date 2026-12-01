# 更新日志

<details>
<summary>订单统计太多时，排序会分批处理</summary>

地区很多时，如果全部统计结果排不进当前的内存额度，数据库会先写临时文件，再合并结果。只看一小页时，只要内存够用就不写盘。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-group-sort-work-mem) · [测试结果](docs/test-report.md#inherited-group-spill-dec01) · [内存和耗时](docs/performance-report-2026-10-30.md#inherited-group-spill-cost)

</details>

<details>
<summary>先列各地区的订单，再列总计</summary>

五笔订单里有一笔没填地区。查询可以把这笔单独列在地区统计里，再另列全部五笔的总计。按页查看时也保持这个顺序。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-order-rollups) · [测试结果](docs/test-report.md#inherited-rollup-order-dec01) · [排序测试](docs/performance-report-2026-10-30.md#inherited-rollup-page-cost)

</details>

<details>
<summary>按各地区自己的门槛筛选订单统计</summary>

两个地区各有两笔订单。地区 1 要求至少两笔，地区 2 要求至少三笔。查询可以从另一张表读取这两个要求，结果只留下地区 1。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-group-thresholds) · [测试结果](docs/test-report.md#inherited-having-subqueries-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#inherited-having-subquery-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
