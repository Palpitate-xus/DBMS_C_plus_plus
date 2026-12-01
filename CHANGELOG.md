# 更新日志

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

<details>
<summary>把订单总表加入同步名单时，已有的地区表也会加入</summary>

如果一张日报表同时属于两个地区，它在名单里只出现一次。以后新建的地区表可以单独加入。

2026-12-01 · [用法示例](docs/MANUAL.md#publication-inherited-orders) · [复制测试](docs/test-report.md#publication-inherited-members-dec01) · [性能对照](docs/performance-report-2026-10-30.md#publication-ordinary-inheritance-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
