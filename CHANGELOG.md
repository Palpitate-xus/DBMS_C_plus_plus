# 更新日志

<details>
<summary>可以按固定时长汇总记录 · 2026-12-11</summary>

用 `date_bin()` 可以把记录按 15 分钟、90 秒等时长分组，也可以自己指定从几点开始划分。

[用法示例](docs/MANUAL.md#date-bin) · [测试结果](docs/test-report.md#date-bin-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-bin-cost-20261211)

</details>

<details>
<summary>查询时可以临时给表的列改名 · 2026-12-11</summary>

用 `FROM orders AS o(order_number)` 可以在这条查询里用 `order_number` 称呼表的第一列，不会改动表本身。

[用法示例](docs/MANUAL.md#table-column-alias-list) · [测试结果](docs/test-report.md#table-column-alias-list-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#wide-table-description-cost-20261211)

</details>

<details>
<summary>查询视图时，客户端能认出列的来源 · 2026-12-11</summary>

客户端可以认出结果里的字段来自哪个视图。给字段换个显示名，也不会认错来源。

[用法示例](docs/MANUAL.md#ordinary-view-column-origin) · [测试结果](docs/test-report.md#ordinary-view-column-origin-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#ordinary-view-column-origin-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
