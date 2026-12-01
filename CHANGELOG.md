# 更新日志

<details>
<summary>查看统计查询实际返回了几个分组</summary>

总表和地区表一共存了五笔订单。查询按地区返回三组时，运行 `EXPLAIN ANALYZE` 也会显示三组，还能看到用了哪些表。

2026-12-01 · [查询示例](docs/MANUAL.md#explain-inherited-groups) · [测试结果](docs/test-report.md#explain-inherited-groups-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#explain-inherited-groups-cost)

</details>

<details>
<summary>按地区统计订单时，会一起算上子表里的订单</summary>

总表、地区表和下属门店一共存了五笔订单。按地区统计，两个地区各有两笔，没填地区的一笔单独成组。同一张表属于两个地区时，每笔订单只算一次。汇总后还可以用 `HAVING` 筛选地区或笔数。

2026-12-01 · [查询示例](docs/MANUAL.md#group-inherited-orders) · [筛选测试](docs/test-report.md#inherited-having-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#inherited-having-cost)

</details>

<details>
<summary>查同一笔订单时，总表和地区表可以按各自的规则算金额</summary>

例如，地区表按当地价格算出 22 元，总表按统一价格算出 12 元。如果写入订单时就把金额存下来，从两张表查到的都是 22 元。

2026-12-01 · [订单示例](docs/MANUAL.md#inherited-order-formulas) · [测试结果](docs/test-report.md#inherited-generation-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#inherited-generation-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
