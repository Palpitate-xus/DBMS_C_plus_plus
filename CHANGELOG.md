# 更新日志

<details>
<summary>用一条短命令查看整张表</summary>

输入 `TABLE stock` 就能查看库存表的所有列。也可以按编号排序，只看编号最大的几条记录。

2026-11-28 · [使用方法](docs/MANUAL.md#table-query) · [测试报告](docs/test-report.md#table-query-root-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-query-root-cost-20261128)

</details>

<details>
<summary>修改表结构前，备份等待时间可以缩短</summary>

例如给订单表加一列时，数据库可以同时保存多个备份文件。操作失败后仍能恢复原来的数据。

2026-11-28 · [测试报告](docs/test-report.md#ddl-backup-parallel-20261128) · [性能报告](docs/performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

</details>

<details>
<summary>可以直接保存整张表的查询结果</summary>

例如把商品库存保存成一份单独的记录。库存有变化后，可以按需更新这份记录。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-table-query-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-table-query-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
