# 更新日志

<details>
<summary>整数清单可以改用更大的整数 · 2026-12-11</summary>

一列整数清单可以换成容纳更大整数的类型，原来的内容、顺序和空项都保留。如果改回去时有数字放不下，数据不会被改坏。

[使用示例](docs/MANUAL.md#alter-indexed-array-type) · [测试结果](docs/test-report.md#indexed-array-rewrite-20261211) · [实际耗时](docs/performance-report-2026-10-30.md#indexed-array-rewrite-cost-20261211)

</details>

<details>
<summary>可以只查列表里一项的内容 · 2026-12-11</summary>

如果一列里存着一张包裹清单，现在可以只查第一个包裹的备注。清单里没有这一项时，结果留空。

[使用示例](docs/MANUAL.md#read-record-array-item) · [测试结果](docs/test-report.md#stored-record-array-subscript-20261211) · [读取耗时](docs/performance-report-2026-10-30.md#stored-record-array-subscript-cost-20261211)

</details>

<details>
<summary>一列里的细项也能增删 · 2026-12-11</summary>

如果一列同时保存包裹和收件人信息，现在可以单独在收件人信息里增删字段。旧记录会保留没删掉的内容，新加的字段则留空。

[使用示例](docs/MANUAL.md#change-nested-composite) · [测试结果](docs/test-report.md#stored-composite-nested-20261211) · [读取耗时](docs/performance-report-2026-10-30.md#stored-composite-nested-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
