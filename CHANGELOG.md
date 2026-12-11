# 更新日志

<details>
<summary>库存合并可以自动记下每笔改动 · 2026-12-11</summary>

开启记录后，可以查到每次合并增加、修改或删除了哪些库存记录，也能看到各仓库的改动。

[用法示例](docs/MANUAL.md#merge-audit-stock-changes) · [测试结果](docs/test-report.md#merge-trigger-events-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-trigger-cost-20261211)

</details>

<details>
<summary>合并库存时直接修改各仓库的库存表 · 2026-12-11</summary>

已有商品在原来的仓库表里修改或删除，新商品写进总表。也可以选择只合并总表中的记录。

[用法示例](docs/MANUAL.md#merge-update-warehouse-tables) · [测试结果](docs/test-report.md#merge-inherited-target-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-inherited-target-cost-20261211)

</details>

<details>
<summary>各仓库的库存可以一起读入 · 2026-12-11</summary>

合并时填一次总库存表的名字，就能读入它下面各仓库的库存。按仓库编号和商品编号一起查找时，数据库也能更快找到对应记录。

[用法示例](docs/MANUAL.md#merge-inherited-inventory) · [测试结果](docs/test-report.md#merge-inherited-source-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
