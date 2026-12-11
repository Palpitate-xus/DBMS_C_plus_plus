# 更新日志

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

<details>
<summary>按当地时间查日志，可以用已有索引 · 2026-12-11</summary>

日志按 UTC 保存时，可以直接用纽约时间查某一刻的记录。数据库会换算时间，再用日志的时间索引查找。遇到夏令时切换，也会检查所有可能匹配的时间。

[用法示例](docs/MANUAL.md#mixed-timestamp-index) · [测试结果](docs/test-report.md#mixed-timestamp-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#mixed-timestamp-index-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
