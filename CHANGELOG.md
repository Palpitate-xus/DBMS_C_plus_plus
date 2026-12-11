# 更新日志

<details>
<summary>同一编号只允许一笔未发货订单 · 2026-12-11</summary>

可以设置成只检查未发货订单的编号。订单改回未发货时，如果已有一笔同编号的未发货订单，数据库会拒绝这次修改。

[用法示例](docs/MANUAL.md#unique-partial-index) · [测试结果](docs/test-report.md#unique-partial-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

</details>

<details>
<summary>可以按编号快速查找未发货订单 · 2026-12-11</summary>

如果经常按编号找未发货的订单，可以给这部分订单建索引。查询写明只找未发货的订单时，数据库可以只在这些记录里查找。

[用法示例](docs/MANUAL.md#query-with-partial-index) · [测试结果](docs/test-report.md#partial-btree-scan-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

</details>

<details>
<summary>可以按当地日期快速查找日志 · 2026-12-11</summary>

可以给日志建立按纽约日期查找的索引。查询某一天时，数据库会按纽约的零点划分日期，夏令时切换的那天也一样。

[用法示例](docs/MANUAL.md#date-trunc-expression-index) · [测试结果](docs/test-report.md#date-trunc-expression-index-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
