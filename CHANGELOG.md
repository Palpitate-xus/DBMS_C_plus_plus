# 更新日志

<details>
<summary>导入遇到正在修改的工单时，会先等待</summary>

按唯一工单编号导入时，如果有人正在修改这张工单，导入会等对方完成，再用最新内容决定是否更新。

2026-11-29 · [测试结果](docs/test-report.md#upsert-current-unique-row) · [性能报告](docs/performance-report-2026-10-30.md#upsert-current-unique-row-cost)

</details>

<details>
<summary>一批导入可以发现重复修改的订单</summary>

如果一批数据里两条记录都想修改同一张订单，数据库会指出这次冲突，并撤销整批修改。

2026-11-29 · [测试结果](docs/test-report.md#reject-duplicate-updates-one-statement) · [性能报告](docs/performance-report-2026-10-30.md#repeated-import-update-cost)

</details>

<details>
<summary>撤销一批改动时，减少重复写盘</summary>

一起撤销多笔订单的修改时，数据库会集中写盘。重启后仍能读到修改前的订单。

2026-11-29 · [测试结果](docs/test-report.md#rollback-batched-table-sync) · [性能报告](docs/performance-report-2026-10-30.md#rollback-batched-table-sync-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
