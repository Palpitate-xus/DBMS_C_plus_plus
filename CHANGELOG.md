# 更新日志

<details>
<summary>应用程序能按原类型读回整张包裹清单 · 2026-12-11</summary>

编号还是整数，空项也还在。使用二进制结果的程序可以直接读回每个包裹的字段，不用自己拆分文本。

[使用说明](docs/MANUAL.md#read-whole-record-array) · [测试结果](docs/test-report.md#stored-record-array-binary-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#stored-record-array-binary-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
