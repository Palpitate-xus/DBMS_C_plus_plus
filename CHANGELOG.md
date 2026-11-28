# 更新日志

<details>
<summary>一条命令查看整张表</summary>

输入 `TABLE stock;` 就能查看库存表里的数据。

2026-11-28 · [使用方法](docs/MANUAL.md#table-query) · [测试报告](docs/test-report.md#table-query-root-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-query-root-cost-20261128)

</details>

<details>
<summary>给表加列时，备份可以更快</summary>

给订单表加一列前，数据库可以同时备份多个文件。操作失败时，备份可用来恢复数据。

2026-11-28 · [测试报告](docs/test-report.md#ddl-backup-parallel-20261128) · [性能报告](docs/performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

</details>

<details>
<summary>可以保存一份当时的库存</summary>

可以把库存表里的数据另存一份，留着以后查。库存变动后，可以手动刷新这份副本。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-table-query-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-table-query-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
