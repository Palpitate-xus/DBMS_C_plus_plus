# 更新日志

<details>
<summary>批量写入时，减少处理同步规则的开销</summary>

如果配置了很多规则，把其他表的数据同步到别处，写入当前表时会少做重复的规则整理。每份规则仍会检查。

2026-11-30 · [测试结果](docs/test-report.md#publication-rule-read) · [性能对照](docs/performance-report-2026-10-30.md#publication-rule-read-cost)

</details>

<details>
<summary>一批记录遇到重复编号时，更新更省时</summary>

例如导入一批订单时，可以选择更新已有编号的订单。某一笔需要重试时，数据库只处理这次用到的编号和记录。

2026-11-30 · [测试结果](docs/test-report.md#conflict-retry-locks) · [性能对照](docs/performance-report-2026-10-30.md#conflict-retry-lock-cost)

</details>

<details>
<summary>撤销修改时，减少日志写盘次数</summary>

如果一次修改把记录挪到了新位置，撤销时可以把两处恢复记录一起写到磁盘。

2026-11-30 · [测试结果](docs/test-report.md#paired-undo-wal-validation) · [性能对照](docs/performance-report-2026-10-30.md#paired-undo-wal-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
