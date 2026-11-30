# 更新日志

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

<details>
<summary>同时添加要同步的表，两人的修改都能保留</summary>

一人把退款表加入同步名单，另一人同时加入费用表。以前两人都看到成功提示，名单里却可能少一张表。修复后测试了 100 次，每次两张表都在。

2026-11-30 · [并发与重启测试](docs/test-report.md#publication-name-writers) · [设置规则的耗时](docs/performance-report-2026-10-30.md#publication-name-lock-timing)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
