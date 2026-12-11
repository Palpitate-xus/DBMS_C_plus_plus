# 更新日志

<details>
<summary>用多张包裹清单一次查到对应订单 · 2026-12-11</summary>

给出几张清单时，数据库按实际内容比较，不再漏掉写法不同、重量相同的订单。新版索引可以把这些查找合在一起做。

[使用说明](docs/MANUAL.md#find-orders-by-record-array-list) · [测试结果](docs/test-report.md#record-array-list-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#record-array-list-cost-20261211)

</details>

<details>
<summary>查找并锁定订单，不会因重量写法不同而漏掉 · 2026-12-11</summary>

锁定订单时按清单的实际值查找。默认设置下，如果另一笔事务先改了订单，数据库会在等到锁后重新核对。已经删除或不再符合条件的订单不会返回。

[使用说明](docs/MANUAL.md#lock-order-by-record-array) · [测试结果](docs/test-report.md#record-array-lock-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#record-array-lock-cost-20261211)

</details>

<details>
<summary>按一张包裹清单查订单，不用逐行找 · 2026-12-11</summary>

表里不允许清单重复时，普通查询可以用新版索引定位订单。重量写成 `1.0` 或 `1.00` 都能查到同一张清单。旧索引照常可用，重建后就能用上这项改进。

[查询示例](docs/MANUAL.md#find-order-by-record-array) · [测试结果](docs/test-report.md#record-array-point-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#record-array-point-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
