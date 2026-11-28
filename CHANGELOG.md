# 更新日志

<details>
<summary>参考另一张表修改订单时少读无关记录</summary>

例如，从修正清单读取新数量时，数据库可以先按店铺和订单号找到要改的订单。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-composite-mutation-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

</details>

<details>
<summary>按订单编号和状态修改数据时少读记录</summary>

例如，给出店铺和订单号后，数据库可以直接找到订单，再检查它是否仍待发货。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#composite-mutation-filter-20261128) · [性能报告](docs/performance-report-2026-10-30.md#composite-mutation-filter-cost-20261128)

</details>

<details>
<summary>按编号批量修改或删除时少读无关记录</summary>

例如，先算出要增加的数量，再修改 21 到 28 号订单时，数据库可以直接找到这个范围内的记录。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#bound-mutation-key-20261128) · [性能报告](docs/performance-report-2026-10-30.md#bound-mutation-key-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
