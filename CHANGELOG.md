# 更新日志

<details>
<summary>2026-12-10 · 可以只重建需要修复的那个索引</summary>

一张表有多个索引时，可以按名字重建其中一个。单独重建普通索引时，也不用先备份整个数据库。事务里的重建仍保留回滚保护。

[使用方法](docs/MANUAL.md#rebuild-one-index) · [故障恢复测试](docs/test-report.md#standalone-reindex-recovery-20261210) · [性能对照](docs/performance-report-2026-10-30.md#standalone-reindex-cost-20261210)

</details>

<details>
<summary>2026-12-10 · 写入失败时，不再往损坏的恢复日志里继续写</summary>

如果恢复日志的末尾已经损坏，数据库会保留原来的日志内容，不会假装这笔事务已经正常结束。正常写入同一个日志文件时，也省去了一次重复的文件检查。

[故障测试](docs/test-report.md#wal-tail-stat-checks-20261202) · [文件访问次数和耗时](docs/performance-report-2026-10-30.md#wal-tail-stat-cost-20261202)

</details>

<details>
<summary>2026-12-02 · 批量新增和修改时，少做重复的索引检查</summary>

如果表没有全文检索等需要额外维护的索引，新增或修改一批记录时，不用每条都去找这类索引。数据库照常检查每条写入所需的恢复信息。

[测试结果](docs/test-report.md#specialized-index-directory-20261202) · [目录读取次数](docs/performance-report-2026-10-30.md#specialized-index-directory-cost-20261202)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
