# 更新日志

<details>
<summary>一条查询就能算最近七天的销量 · 2026-12-11</summary>

可以按日期或时间划范围。比如每看一笔订单，就计算它当天和前六天的销量，不用先补出没卖货的日期。

[用法示例](docs/MANUAL.md#calendar-window-range) · [测试结果](docs/test-report.md#temporal-window-range-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#temporal-window-range-cost-20261211)

</details>

<details>
<summary>数附近有几笔订单，不必逐笔再数 · 2026-12-11</summary>

算每笔订单前后的记录数时，可以直接得出数量。取附近的第几笔时，也不用从第一笔开始找。

[用法示例](docs/MANUAL.md#nearby-window-rows) · [测试结果](docs/test-report.md#window-indexed-frames-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#window-indexed-frames-cost-20261211)

</details>

<details>
<summary>拼好的文字也能排对顺序 · 2026-12-11</summary>

比如把姓和名拼在一起再排序。不论写这列的名字，还是写它是第几列，都会按同一套规则排。

[用法示例](docs/MANUAL.md#order-by-computed-text) · [测试结果](docs/test-report.md#projected-text-order-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#projected-text-order-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
