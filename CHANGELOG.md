# 更新日志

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

<details>
<summary>当地时间可以和 UTC 时间直接比较 · 2026-12-11</summary>

把数据库连接的时区设为纽约后，查询会把冬天的当地零点和 UTC 的早上 5 点当成同一时刻。

[用法示例](docs/MANUAL.md#compare-local-and-zoned-time) · [测试结果](docs/test-report.md#mixed-timestamp-comparison-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
