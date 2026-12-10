# 更新日志

<details>
<summary>已存入表的数据可以改字段名 · 2026-12-10</summary>

给表中一组数据里的字段改名时，已有内容会保留。例如把「备注」改叫「留言」，不需要重填数据。引用它的视图仍可以保留原来的输出列名。

[使用示例](docs/MANUAL.md#rename-composite-attribute) · [测试结果](docs/test-report.md#composite-layout-ddl-20261210) · [变更耗时](docs/performance-report-2026-10-30.md#composite-layout-ddl-cost-20261210)

</details>

<details>
<summary>多项信息可以一起从文本读入 · 2026-12-10</summary>

可以把商品编号和备注写成 `(7,待发货)` 后一起读入。编号会按数字检查，备注里的空格会保留，没填备注和填空字符串也不会混在一起。

[使用示例](docs/MANUAL.md#input-composite-text) · [测试结果](docs/test-report.md#named-record-input-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#named-record-input-cost-20261210)

</details>

<details>
<summary>可以只改备注，不必重写编号 · 2026-12-10</summary>

用 `UPDATE … SET info.note = …` 就能只改备注，编号不会变。如果原来整组没填，可以先填备注，其他字段继续留空。

[使用示例](docs/MANUAL.md#update-composite-field) · [测试结果](docs/test-report.md#composite-field-update-20261210) · [更新耗时](docs/performance-report-2026-10-30.md#composite-field-update-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
