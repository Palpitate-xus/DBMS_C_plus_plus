# 更新日志

<details>
<summary>统计订单中的商品种类更快了</summary>

从 1,000 条订单明细里数出 500 种商品，两轮本机磁盘测试分别从 616 毫秒降到 17 毫秒、从 733 毫秒降到 145 毫秒。每种价格只算一次时，旧版可能把平均价算成 0，这次也已修复。

2026-11-28 · [查询示例](docs/MANUAL.md#distinct-products) · [测试结果](docs/test-report.md#distinct-products-20261128) · [性能报告](docs/performance-report-2026-10-30.md#distinct-products-cost-20261128)

</details>

<details>
<summary>用订单号查一笔订单更快了</summary>

给订单号建好索引后，用 `item-0017` 这样的编号查订单，只需读取匹配的那一行。在有 2,048 笔订单的表里，两轮本机磁盘测试从 28–29 毫秒缩短到约 7 毫秒。

2026-11-28 · [查询示例](docs/MANUAL.md#text-order-code) · [测试结果](docs/test-report.md#text-order-code-20261128) · [性能报告](docs/performance-report-2026-10-30.md#text-order-code-cost-20261128)

</details>

<details>
<summary>合计前 17 笔订单时，只读这 17 笔</summary>

测试表有 2,048 笔订单，按整数订单号建了主键。按编号选出前 17 笔并合计数量，两轮本机磁盘测试从 21–22 毫秒缩短到约 5 毫秒。

2026-11-28 · [SQL 示例](docs/MANUAL.md#aggregate-key-filter) · [测试结果](docs/test-report.md#aggregate-key-filter-20261128) · [性能报告](docs/performance-report-2026-10-30.md#aggregate-key-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
