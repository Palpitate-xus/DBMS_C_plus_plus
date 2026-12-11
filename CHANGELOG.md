# 更新日志

<details>
<summary>比较包裹清单时，按实际数值比较 · 2026-12-11</summary>

两张清单只差重量写成 `1.0` 和 `1.00` 时，查询会把它们视为相同。排序时，`2` 也会排在 `10` 前面。

[使用说明](docs/MANUAL.md#compare-whole-record-arrays) · [测试结果](docs/test-report.md#stored-record-array-comparison-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#stored-record-array-comparison-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
