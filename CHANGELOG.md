# 更新日志

<details>
<summary>两张工单可以直接对调编号</summary>

修改时可以把工单 1 和工单 2 的编号一次对调。把编号检查设在这次修改结束时，数据库就会根据对调后的结果判断有没有重复。

2026-11-29 · [SQL 示例](docs/MANUAL.md#swap-work-order-codes) · [测试结果](docs/test-report.md#deferrable-unique-statements) · [性能报告](docs/performance-report-2026-10-30.md#deferrable-unique-cost)

</details>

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

[查看更早的更新](docs/archive/CHANGELOG.md)
