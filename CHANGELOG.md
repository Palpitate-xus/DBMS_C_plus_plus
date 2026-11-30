# 更新日志

<details>
<summary>清空 64 行数据的表，两轮测试都更快</summary>

清空表前，数据库要备份原数据，以便出错时恢复。现在几个备份文件可以同时写入。在本机磁盘上清空一张 64 行的表，两轮测试分别快了约 23% 和 15%。其他大小的表有快有慢。[查看性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap)

2026-11-30 · [性能报告](docs/performance-report-2026-10-30.md#truncate-backup-overlap) · [恢复测试](docs/test-report.md#truncate-backup-overlap-recovery)

</details>

<details>
<summary>清空表时误选了汇总视图，整条命令会停下来</summary>

假设订单明细存在表里，每日汇总存在物化视图里。如果在同一条 `TRUNCATE` 命令中写上这两个名字，数据库会指出哪个对象不能清空。订单明细和每日汇总都会保留。

2026-11-30 · [测试结果](docs/test-report.md#truncate-table-kinds) · [性能对照](docs/performance-report-2026-10-30.md#truncate-table-kind-cost)

</details>

<details>
<summary>清空订单时，不再误删归档记录</summary>

如果订单明细引用了订单，执行 `TRUNCATE orders CASCADE` 也会清空明细。过去，归档表只要继承了明细表的列，就可能被一起清空。现在，没有引用订单的这类归档表会保留原有记录。

2026-11-30 · [测试结果](docs/test-report.md#truncate-cascade-inheritance) · [性能对照](docs/performance-report-2026-10-30.md#truncate-cascade-chain-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
