# 更新日志

<details>
<summary>刷新保存的查询结果时，少做重复备份</summary>

比如重新保存一批订单金额时，整批写入共用刷新前的备份，失败时可以一起撤销。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-populate-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-populate-cost-20261128)

</details>

<details>
<summary>可以保存查询算出的金额</summary>

比如每天保存一份订单金额，等底表更新后再刷新这份结果。

2026-11-28 · [使用方法](docs/MANUAL.md#materialized-view) · [测试报告](docs/test-report.md#matview-projection-20261128) · [性能报告](docs/performance-report-2026-10-30.md#matview-projection-cost-20261128)

</details>

<details>
<summary>同步库存时，可以直接读取补货视图</summary>

比如先建一个只显示已确认补货单的视图，以后每次同步都可以直接使用它。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-view-source-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-view-source-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
