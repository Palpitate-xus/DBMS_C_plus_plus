# 更新日志

<details>
<summary>只查清单里的一项，不再整理其他项 · 2026-12-11</summary>

比如只取第一个包裹时，数据库仍会检查清单的格式，但不会逐项整理其他包裹的信息。

[使用示例](docs/MANUAL.md#read-record-array-item) · [测试结果](docs/test-report.md#array-item-scan-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#array-item-scan-cost-20261211)

</details>

<details>
<summary>整数清单可以改成存更大的数 · 2026-12-11</summary>

改完后，原来的数字、顺序和空项都保留。如果改回去时有数字放不下，这次修改会被拒绝，原数据不变。

[使用示例](docs/MANUAL.md#alter-indexed-array-type) · [测试结果](docs/test-report.md#indexed-array-rewrite-20261211) · [实际耗时](docs/performance-report-2026-10-30.md#indexed-array-rewrite-cost-20261211)

</details>

<details>
<summary>可以直接查清单里某个包裹的备注 · 2026-12-11</summary>

比如只查第一个包裹的备注，不用取回整张清单。如果没有第一个包裹，查询会返回空值。

[使用示例](docs/MANUAL.md#read-record-array-item) · [测试结果](docs/test-report.md#stored-record-array-subscript-20261211) · [读取耗时](docs/performance-report-2026-10-30.md#stored-record-array-subscript-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
