# 更新日志

<details>
<summary>只用订单编号计算，不必读包裹清单 · 2026-12-11</summary>

同一行里既有编号也有清单时，只算 `订单编号 + 1` 不必读清单。给包裹加上重量后，只查第一个包裹，也不必逐个处理其他包裹。

[测试结果](docs/test-report.md#stored-array-projection-demand-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
