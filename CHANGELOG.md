# 更新日志

<details>
<summary>清空表时误选物化视图，会提示错误并保留数据</summary>

比如订单表保存明细，日报用物化视图保存汇总结果。如果把两者一起交给清空命令，数据库会提示日报不能这样清空，订单和日报都还在。

2026-11-30 · [测试结果](docs/test-report.md#truncate-table-kinds) · [性能对照](docs/performance-report-2026-10-30.md#truncate-table-kind-cost)

</details>

<details>
<summary>级联清空订单时，保留没有引用订单的归档记录</summary>

订单明细用外键引用订单，归档表只继承明细表的列。以前清空订单和明细时，归档记录也会被清掉。现在明细会清空，归档记录会保留。

2026-11-30 · [测试结果](docs/test-report.md#truncate-cascade-inheritance) · [性能对照](docs/performance-report-2026-10-30.md#truncate-cascade-chain-cost)

</details>

<details>
<summary>清空多张表超时，会提示哪张表被锁住</summary>

比如同时清空书目表和订单表时，另一个连接锁住了订单表。等待超时后，错误消息会指出订单表，两张表里的数据都还在。

2026-11-30 · [测试结果](docs/test-report.md#truncate-locked-group) · [性能对照](docs/performance-report-2026-10-30.md#truncate-locked-group-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
