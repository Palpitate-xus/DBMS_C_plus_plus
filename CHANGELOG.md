# 更新日志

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

<details>
<summary>查看哪些表、哪些列会同步</summary>

查询 `pg_publication_tables` 可以看到哪些表在同步名单里、每张表选了哪些列。比如，你把退款表加进名单，提交后其他连接就能看到它。

2026-11-30 · [查询示例](docs/MANUAL.md#22-复制与高可用) · [测试结果](docs/test-report.md#publication-membership-session-visibility)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
