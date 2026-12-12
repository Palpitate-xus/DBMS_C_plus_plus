# 更新日志

<details>
<summary>批量更新时，维护索引更快 · 2026-12-12</summary>

B 树索引会使用处理器提供的指令加速校验。没有这些指令的机器可以用软件快速计算。已有索引可以继续使用，无需重建。

[测试结果](docs/test-report.md#btree-page-checksum-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#btree-page-checksum-cost-20261212)

</details>

<details>
<summary>合并返回结果时，按编号查表更快 · 2026-12-12</summary>

返回结果需要从另一张表取值时，可以按整数主键直查。数据库会先确认找到的记录是这条语句能读到的版本。一次返回 64 条结果的测试中，查询表读取量从 4,096 行降到 64 行。

[测试结果](docs/test-report.md#merge-returning-index-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-returning-index-cost-20261212)

</details>

<details>
<summary>合并可以在返回结果时查询另一张表 · 2026-12-12</summary>

返回列表中的子查询可使用当前行的旧值、新值、来源值和操作名称。查不到记录时返回空值，查到多行时撤销本次合并。

[测试结果](docs/test-report.md#merge-returning-subquery-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#merge-returning-subquery-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
