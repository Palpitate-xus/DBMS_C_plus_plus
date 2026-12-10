# 更新日志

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

<details>
<summary>2026-12-02 · 一次写入多条记录，少做重复检查</summary>

例如一次导入一批订单，如果表没有全文搜索等需要额外维护的索引，就不用每写一笔都检查一遍。用于恢复数据的检查照常进行。

[测试结果](docs/test-report.md#specialized-index-directory-20261202) · [目录读取次数](docs/performance-report-2026-10-30.md#specialized-index-directory-cost-20261202)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
