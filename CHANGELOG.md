# 更新日志

<details>
<summary>磁盘上清空一张有 64 行的表，两轮测试都更快</summary>

单独执行清空命令时，数据库会先备份文件，方便失败后恢复数据。现在可以同时写几个文件。本机两轮测试中，清空 64 行的用时分别从 472 降到 365 毫秒、从 609 降到 519 毫秒。空表和更大记录的结果见[性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap)。

2026-11-30 · [性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap) · [恢复测试](docs/test-report.md#truncate-backup-overlap-recovery)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
