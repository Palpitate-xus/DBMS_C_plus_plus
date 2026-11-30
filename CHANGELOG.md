# 更新日志

<details>
<summary>撤销修改时，减少日志写盘次数</summary>

如果一次修改把记录挪到了新位置，撤销时可以把两处恢复记录一起写到磁盘。

2026-11-30 · [测试结果](docs/test-report.md#paired-undo-wal-validation) · [性能对照](docs/performance-report-2026-10-30.md#paired-undo-wal-cost)

</details>

<details>
<summary>批量添加记录时，减少重复工作</summary>

数据库为整批记录统一准备撤销。如果添加到一半出错，已经添加的记录会一起撤销。

2026-11-30 · [测试结果](docs/test-report.md#ordinary-batch-insert-rollback) · [性能对照](docs/performance-report-2026-10-30.md#ordinary-batch-insert-cost)

</details>

<details>
<summary>有人在改编号时，想用旧编号要先等</summary>

比如订单正从 10 改为 11，另一笔写入想用 10 时会先等。改号保存后可以使用 10，改号撤销后 10 仍归原来的订单。

2026-11-29 · [测试结果](docs/test-report.md#primary-key-concurrent-writes) · [性能对照](docs/performance-report-2026-10-30.md#primary-key-write-scaling-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
