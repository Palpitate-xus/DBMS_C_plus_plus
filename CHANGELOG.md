# 更新日志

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

<details>
<summary>三角函数可以直接用角度 · 2026-12-11</summary>

不用先把角度换成弧度。用 `sind(30)` 得到 0.5，用 `cosd(90)` 得到 0。

[用法示例](docs/MANUAL.md#degree-trigonometry) · [测试结果](docs/test-report.md#degree-trigonometry-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#degree-trigonometry-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
