# 更新日志

<details>
<summary>一列里的细项也能增删 · 2026-12-11</summary>

如果一列同时保存包裹和收件人信息，现在可以单独在收件人信息里增删字段。旧记录会保留没删掉的内容，新加的字段则留空。

[使用示例](docs/MANUAL.md#change-nested-composite) · [测试结果](docs/test-report.md#stored-composite-nested-20261211) · [读取耗时](docs/performance-report-2026-10-30.md#stored-composite-nested-cost-20261211)

</details>

<details>
<summary>删掉的字段不会带回旧值 · 2026-12-10</summary>

比如删掉地址里的「备注」，再加一个同名的「备注」。旧记录里的新备注会留空，其他内容不变。

[使用示例](docs/MANUAL.md#drop-stored-composite) · [测试结果](docs/test-report.md#stored-composite-drop-20261210) · [读取耗时](docs/performance-report-2026-10-30.md#stored-composite-drop-cost-20261210)

</details>

<details>
<summary>加字段不用重填旧数据 · 2026-12-10</summary>

给订单信息加上「发货时间」时，已有订单不用重填。新字段在旧记录里留空。

[使用示例](docs/MANUAL.md#append-stored-composite) · [测试结果](docs/test-report.md#stored-composite-append-20261210) · [读取耗时](docs/performance-report-2026-10-30.md#stored-composite-append-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
