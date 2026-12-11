# 更新日志

<details>
<summary>给包裹清单排序时，2 公斤排在 10 公斤前面 · 2026-12-11</summary>

查询按数字比较重量，不按写法比较。所以两张清单如果只差 `1.0` 和 `1.00` 这两种写法，也会被视为相同。

[使用说明](docs/MANUAL.md#compare-whole-record-arrays) · [测试结果](docs/test-report.md#stored-record-array-comparison-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#stored-record-array-comparison-cost-20261211)

</details>

<details>
<summary>给包裹加上重量，不用重做订单编号索引 · 2026-12-11</summary>

包裹清单里多了一个重量字段，原来用于按订单编号快速查找的索引不用删掉重建。

[使用说明](docs/MANUAL.md#change-record-fields-with-indexes) · [测试结果](docs/test-report.md#stored-record-index-dependencies-20261211) · [修改耗时](docs/performance-report-2026-10-30.md#stored-record-index-dependencies-cost-20261211)

</details>

<details>
<summary>程序可以直接读取包裹清单里的数字和空项 · 2026-12-11</summary>

如果客户端以二进制格式读取清单，收到的编号还是整数，空项也不会丢，不用再自己从一段文字里拆出来。

[使用说明](docs/MANUAL.md#read-whole-record-array) · [测试结果](docs/test-report.md#stored-record-array-binary-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#stored-record-array-binary-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
