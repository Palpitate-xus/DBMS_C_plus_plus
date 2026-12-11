# 更新日志

<details>
<summary>锁定订单时，也能认出写法不同的同一张清单 · 2026-12-11</summary>

锁定订单时按清单的实际值查找。默认设置下，如果另一笔事务先改了订单，数据库会在等到锁后重新核对。已经删除或不再符合条件的订单不会返回。

[使用说明](docs/MANUAL.md#lock-order-by-record-array) · [测试结果](docs/test-report.md#record-array-lock-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#record-array-lock-cost-20261211)

</details>

<details>
<summary>按整张包裹清单查订单，可以更快 · 2026-12-11</summary>

表里不允许清单重复时，普通查询可以用新版索引定位订单。重量写成 `1.0` 或 `1.00` 都能查到同一张清单。旧索引照常可用，重建后就能用上这项改进。

[查询示例](docs/MANUAL.md#find-order-by-record-array) · [测试结果](docs/test-report.md#record-array-point-20261211) · [查询耗时](docs/performance-report-2026-10-30.md#record-array-point-cost-20261211)

</details>

<details>
<summary>保存新清单，不必每次都查整张表 · 2026-12-11</summary>

对于符合条件的清单，数据库可以按内容查找重复。在没有其他写入影响结果时，找不到就不用再查整张表。已有的索引可以继续使用，重建对应的索引后就能用上这项改进。

[使用说明](docs/MANUAL.md#record-array-disk-keys) · [测试结果](docs/test-report.md#record-array-disk-keys-20261211) · [写入耗时](docs/performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
