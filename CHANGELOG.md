# 更新日志

<details>
<summary>未发货的订单可以单独建索引 · 2026-12-11</summary>

如果经常按编号找未发货的订单，可以给这部分订单建索引。查询写明只找未发货的订单时，数据库可以只在这些记录里查找。

[用法示例](docs/MANUAL.md#query-with-partial-index) · [测试结果](docs/test-report.md#partial-btree-scan-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

</details>

<details>
<summary>查某地一整天的日志，可以建索引 · 2026-12-11</summary>

可以给日志建立按纽约日期查找的索引。查询某一天时，数据库会按纽约的零点划分日期，夏令时切换的那天也一样。

[用法示例](docs/MANUAL.md#date-trunc-expression-index) · [测试结果](docs/test-report.md#date-trunc-expression-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

</details>

<details>
<summary>用具体时间查订单日期，也能用索引 · 2026-12-11</summary>

UTC 的 6 月 30 日 16:00 是北京时间的 7 月 1 日零点。按北京时间用这个时刻查订单日期，数据库可以用索引找到 7 月 1 日的订单。

新建或重建的日期索引会把 `2000-1-1` 和 `2000-01-01` 当成同一天。

[用法示例](docs/MANUAL.md#date-column-index) · [测试结果](docs/test-report.md#date-column-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-column-index-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
