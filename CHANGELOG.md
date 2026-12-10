# 更新日志

<details>
<summary>2026-12-10 · 普通读写少重写一份文件</summary>

建表时数据库会分配编号。查询或修改现有数据时，如果编号和文件都没变，就不再重写。建表需要新编号，或恢复时发现文件变了，仍会按原规则保存。

[测试结果](docs/test-report.md#oid-counter-receipt-20261210) · [文件访问次数与耗时](docs/performance-report-2026-10-30.md#oid-counter-receipt-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 修复一个索引，不用重建整张表的索引</summary>

指定索引名字即可重建它，其他索引不动。单独重建普通索引时，不用先备份整个数据库。生成新索引期间，其他表可以继续写入。如果是在一笔事务里重建，撤销这笔事务也会撤销重建。

[使用方法](docs/MANUAL.md#rebuild-one-index) · [换文件时的写入测试](docs/test-report.md#reindex-publication-writes-20261210) · [故障恢复测试](docs/test-report.md#standalone-reindex-recovery-20261210) · [性能对照](docs/performance-report-2026-10-30.md#standalone-reindex-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 发现恢复日志损坏，就停止往里写</summary>

数据库会保留原来的记录，并报告写入失败。这些记录是意外关机后恢复数据用的。正常写入同一个日志文件时，也少做了一次重复检查。

[故障测试](docs/test-report.md#wal-tail-stat-checks-20261202) · [文件访问次数和耗时](docs/performance-report-2026-10-30.md#wal-tail-stat-cost-20261202)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
