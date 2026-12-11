# 更新日志

<details>
<summary>给包裹加字段，可以保留无关索引 · 2026-12-11</summary>

比如给包裹加上重量，按订单编号查找用的索引可以原样保留。不用先删掉索引再建一次。

[使用说明](docs/MANUAL.md#change-record-fields-with-indexes) · [测试结果](docs/test-report.md#stored-record-index-dependencies-20261211) · [修改耗时](docs/performance-report-2026-10-30.md#stored-record-index-dependencies-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
