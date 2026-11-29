# 更新日志

<details>
<summary>同时改多个配送区编号，保存更快了</summary>

一次更改多个配送区的编号并更新对应订单时，数据库可以一起核对旧编号，省去逐个查表的时间。

2026-11-29 · [测试结果](docs/test-report.md#deferred-parent-batch-tests) · [性能报告](docs/performance-report-2026-10-30.md#deferred-parent-batch-cost)

</details>

<details>
<summary>批量更改订单的配送区，保存更快了</summary>

多笔订单换到已有的配送区时，数据库能直接找到对应的记录，省去反复查整张表的时间。

2026-11-29 · [测试结果](docs/test-report.md#deferred-key-index-checks) · [性能报告](docs/performance-report-2026-10-30.md#deferred-key-index-cost)

</details>

<details>
<summary>可以一起改配送区编号和使用它的订单</summary>

把检查设为保存时进行，就能先改配送区编号，再改订单。如果保存时还有订单用了旧编号，这次修改会全部撤销。

2026-11-29 · [SQL 示例](docs/MANUAL.md#change-delivery-zone-code) · [测试结果](docs/test-report.md#deferred-parent-keys) · [性能报告](docs/performance-report-2026-10-30.md#deferred-parent-keys-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
