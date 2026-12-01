# 更新日志

<details>
<summary>总表和地区表可以用各自的金额公式</summary>

同一笔地区订单，查总表时可以按总表的规则算金额，查地区表时可以用当地规则。如果金额在写入时就已算好，两边都会读到存下来的值。

2026-12-01 · [订单示例](docs/MANUAL.md#inherited-order-formulas) · [测试结果](docs/test-report.md#inherited-generation-dec01) · [查询耗时](docs/performance-report-2026-10-30.md#inherited-generation-cost)

</details>

<details>
<summary>同步订单表时，也会同步已有的地区子表</summary>

把订单表加入同步名单时，已有的地区子表也会加入。如果一张日报表同时属于两个地区，它的每条改动只会出现一次。后来新建的子表可以单独加入。

2026-12-01 · [用法示例](docs/MANUAL.md#publication-inherited-orders) · [复制测试](docs/test-report.md#publication-inherited-members-dec01) · [性能对照](docs/performance-report-2026-10-30.md#publication-ordinary-inheritance-cost)

</details>

<details>
<summary>查看哪些表、哪些列会同步</summary>

查询 `pg_publication_tables` 可以看到哪些表在同步名单里、每张表选了哪些列。比如，你把退款表加进名单，提交后其他连接就能看到它。

2026-11-30 · [查询示例](docs/MANUAL.md#22-复制与高可用) · [测试结果](docs/test-report.md#publication-membership-session-visibility)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
