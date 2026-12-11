# 更新日志

<details>
<summary>只差一微秒，也能按时间排对 · 2026-12-11</summary>

订单、日志的时间即使只差一微秒，也会按先后顺序排列。带时区的时间戳按实际发生的时刻比较。

[用法示例](docs/MANUAL.md#sort-by-event-time) · [测试结果](docs/test-report.md#temporal-order-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#temporal-order-cost-20261211)

</details>

<details>
<summary>跨夏令时，也能按当地的一天统计 · 2026-12-11</summary>

换钟那天，当地的一天可能只有 23 小时。现在可以选择按当地的一天统计，或者固定往前数 24 小时。

[用法示例](docs/MANUAL.md#zoned-window-range) · [测试结果](docs/test-report.md#zoned-window-range-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#zoned-window-range-cost-20261211)

</details>

<details>
<summary>一条查询就能算最近七天的销量 · 2026-12-11</summary>

可以按日期或时间划范围。比如每看一笔订单，就计算它当天和前六天的销量，不用先补出没卖货的日期。

[用法示例](docs/MANUAL.md#calendar-window-range) · [测试结果](docs/test-report.md#temporal-window-range-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#temporal-window-range-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
