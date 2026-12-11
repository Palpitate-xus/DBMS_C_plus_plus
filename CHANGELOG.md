# 更新日志

<details>
<summary>取清单的一项不用拆开整张清单 · 2026-12-11</summary>

查包裹清单里的第一项或最后一项时，数据库只整理要返回的那一项，仍会检查整张清单是否完整。

[使用示例](docs/MANUAL.md#read-record-array-item) · [测试结果](docs/test-report.md#array-item-scan-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#array-item-scan-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
