# 更新日志

<details>
<summary>重复建视图时，可以保留已有结果</summary>

每天运行同一段建视图脚本时，可以跳过已经建好的视图，保留其中保存的数据。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-ddl-preflight-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

</details>

<details>
<summary>批量刷新时，少做重复检查</summary>

比如刷新去年的订单金额时，数据库会把表结构读好，再用它保存这一批结果。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-write-metadata-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

</details>

<details>
<summary>刷新保存的查询结果时，少做重复备份</summary>

比如重新保存一批订单金额时，整批写入共用刷新前的备份，失败时可以一起撤销。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-populate-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-populate-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
