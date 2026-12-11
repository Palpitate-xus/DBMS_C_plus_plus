# 更新日志

<details>
<summary>可以给清单里的每一项增删字段 · 2026-12-11</summary>

比如给每个包裹加一个重量。旧包裹的重量留空，其他内容不变。删掉备注后再加一个同名备注，也不会带回旧值。

[使用示例](docs/MANUAL.md#change-record-array-fields) · [测试结果](docs/test-report.md#stored-record-array-evolution-20261211) · [实际耗时](docs/performance-report-2026-10-30.md#stored-record-array-evolution-cost-20261211)

</details>

<details>
<summary>只查清单里的一项，不再整理其他项 · 2026-12-11</summary>

如果清单各项的字段定义没有改过，只取第一个包裹时，数据库会检查清单格式，但不会逐项整理其他包裹的信息。

[使用示例](docs/MANUAL.md#read-record-array-item) · [测试结果](docs/test-report.md#array-item-scan-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#array-item-scan-cost-20261211)

</details>

<details>
<summary>整数清单可以改成存更大的数 · 2026-12-11</summary>

改完后，原来的数字、顺序和空项都保留。如果改回去时有数字放不下，这次修改会被拒绝，原数据不变。

[使用示例](docs/MANUAL.md#alter-indexed-array-type) · [测试结果](docs/test-report.md#indexed-array-rewrite-20261211) · [实际耗时](docs/performance-report-2026-10-30.md#indexed-array-rewrite-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
