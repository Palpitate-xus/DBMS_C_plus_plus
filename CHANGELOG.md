# 更新日志

<details>
<summary>一批新增记录只准备一次撤销</summary>

新增一批记录时，数据库只准备一次撤销。如果中途出错，这一批会一起撤销。

2026-11-30 · [测试结果](docs/test-report.md#ordinary-batch-insert-rollback) · [性能对照](docs/performance-report-2026-10-30.md#ordinary-batch-insert-cost)

</details>

<details>
<summary>订单改号时，旧编号会先保留</summary>

有人正在改订单编号时，其他写入要用旧编号会先等，等对方确认或撤销后再判断能不能用。

2026-11-29 · [测试结果](docs/test-report.md#primary-key-concurrent-writes) · [性能对照](docs/performance-report-2026-10-30.md#primary-key-write-scaling-cost)

</details>

<details>
<summary>结束待确认的写入时，少读旧日志</summary>

日志里积累了很多其他写入时，确认或撤销一笔改动可以从最近的日志查起。

2026-11-29 · [测试结果](docs/test-report.md#prepared-wal-tail-validation) · [性能报告](docs/performance-report-2026-10-30.md#prepared-wal-tail-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
