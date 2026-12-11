# 更新日志

<details>
<summary>改订单或删订单，也能按包裹清单快速找到目标 · 2026-12-11</summary>

用少量清单筛选要改或要删的订单时，可以用新版索引减少读取。没有合适的索引时，仍按原来的方式查找。同时修复了重启时重建清单索引可能导致数据库启动失败的问题。

[使用示例](docs/MANUAL.md#change-orders-by-record-array) · [测试结果](docs/test-report.md#record-array-mutation-20261211) · [写入耗时](docs/performance-report-2026-10-30.md#record-array-mutation-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
