# 更新日志

<details>
<summary>重复运行统计脚本时，可以保留已有结果</summary>

用 `CREATE MATERIALIZED VIEW IF NOT EXISTS` 保存一份销售统计。如果这份统计已经存在，再运行脚本时会保留已有数据。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-ddl-preflight-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

</details>

<details>
<summary>重新生成统计时，省去逐行读取表结构</summary>

例如重新生成一份库存统计时，数据库可以在写入整批数据时沿用已读取的列信息，省去逐行重复读取。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-write-metadata-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

</details>

<details>
<summary>重新保存查询结果时，整批写入共用一份备份</summary>

例如重新汇总订单金额时，数据库会备份更新前的数据。如果写入失败，可以用这份备份恢复原来的结果。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-populate-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-populate-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
