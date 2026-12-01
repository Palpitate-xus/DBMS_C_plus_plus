# 更新日志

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

<details>
<summary>统计订单时，也会算上地区表和门店表里的订单</summary>

总表、地区表和门店表一共存了五笔订单。按地区统计，两个地区各有两笔，没填地区的一笔单独算。同一张门店表即使归两个地区管理，每笔订单也只算一次。

2026-12-01 · [查询示例](docs/MANUAL.md#group-inherited-orders) · [筛选测试](docs/test-report.md#inherited-having-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#inherited-having-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
