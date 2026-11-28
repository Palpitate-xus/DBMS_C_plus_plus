# 更新日志

<details>
<summary>可以直接保存整张表的查询结果</summary>

例如把商品库存保存成一份单独的记录。库存有变化后，可以按需更新这份记录。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-table-query-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-table-query-cost-20261128)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
