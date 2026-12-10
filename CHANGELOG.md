# 更新日志

<details>
<summary>可以只改备注，不必重写编号 · 2026-12-10</summary>

用 `UPDATE … SET info.note = …` 就能只改备注，编号不会变。如果原来整组没填，可以先填备注，其他字段继续留空。

[使用示例](docs/MANUAL.md#update-composite-field) · [测试结果](docs/test-report.md#composite-field-update-20261210) · [更新耗时](docs/performance-report-2026-10-30.md#composite-field-update-cost-20261210)

</details>

<details>
<summary>存进一列的编号和备注可以分别读回 · 2026-12-10</summary>

把编号和备注写进同一列后，查询还能单独取出编号、比较大小或按整组排序。备注里的空格和反斜杠会保留，没填备注也不会和空字符串混在一起。

[使用示例](docs/MANUAL.md#store-composite-fields) · [测试结果](docs/test-report.md#stored-composite-values-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#stored-composite-read-cost-20261210)

</details>

<details>
<summary>成组的数据也能按数字大小排序 · 2026-12-10</summary>

把商品编号和备注一起排序时，先比较编号，例如 `2` 排在 `10` 前面。编号相同才比较备注，没填的备注排在已填的后面。

[使用示例](docs/MANUAL.md#compare-composite-fields) · [测试结果](docs/test-report.md#composite-comparison-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-comparison-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
