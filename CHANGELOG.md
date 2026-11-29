# 更新日志

<details>
<summary>多人改编号时，会等旧编号释放</summary>

例如，甲把编号 10 改成 11，乙想用编号 10。甲提交修改后，乙就可以用 10。如果甲撤销修改，编号 10 仍被占用。

2026-11-29 · [测试结果](docs/test-report.md#unique-reuse-concurrent) · [性能报告](docs/performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

</details>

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

[查看更早的更新](docs/archive/CHANGELOG.md)
