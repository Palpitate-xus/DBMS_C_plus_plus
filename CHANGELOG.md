# 更新日志

<details>
<summary>内存较小时，给清单排序比以前快 · 2026-12-11</summary>

数据库借用磁盘给清单排序时，不再为每个包裹重复写下重量、备注这些字段的说明。结果顺序不变。

[测试结果](docs/test-report.md#typed-sort-type-sharing-20261211) · [排序耗时](docs/performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

</details>

<details>
<summary>给包裹清单排序时，2 公斤排在 10 公斤前面 · 2026-12-11</summary>

查询按数字比较重量，不按写法比较。所以两张清单如果只差 `1.0` 和 `1.00` 这两种写法，也会被视为相同。

[使用说明](docs/MANUAL.md#compare-whole-record-arrays) · [测试结果](docs/test-report.md#stored-record-array-comparison-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#stored-record-array-comparison-cost-20261211)

</details>

<details>
<summary>给包裹加上重量，照样能按订单编号快速查找 · 2026-12-11</summary>

包裹清单里多了一个重量字段，原来用于按订单编号快速查找的索引不用删掉重建。

[使用说明](docs/MANUAL.md#change-record-fields-with-indexes) · [测试结果](docs/test-report.md#stored-record-index-dependencies-20261211) · [修改耗时](docs/performance-report-2026-10-30.md#stored-record-index-dependencies-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
