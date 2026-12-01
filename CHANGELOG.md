# 更新日志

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

<details>
<summary>查看统计查询实际返回了几个分组</summary>

总表和地区表一共存了五笔订单，按地区统计后得到三组。现在可以看到这次查询读了哪些表、用了多少时间、最后返回了几组。

2026-12-01 · [查询示例](docs/MANUAL.md#explain-inherited-groups) · [测试结果](docs/test-report.md#explain-inherited-groups-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#explain-inherited-groups-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
