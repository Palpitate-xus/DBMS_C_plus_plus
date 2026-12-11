# 更新日志

<details>
<summary>可以让重复的小计规则只算一次 · 2026-12-11</summary>

一条查询可以组合多套小计规则。要求去掉重复规则时，数据库会在统计之前合并它们。不同规则算出一样的结果，仍各自保留一行。

[使用说明](docs/MANUAL.md#distinct-grouping-sets) · [测试结果](docs/test-report.md#distinct-grouping-sets-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#distinct-grouping-sets-cost-20261211)

</details>

<details>
<summary>查一张表，不必反复翻整份父子表关系 · 2026-12-11</summary>

数据库会记住未变化的父子表关系，按表查找用得上的子表。增删子表、改名或撤销改动后，会使用新的关系，不继续用旧清单。

[使用说明](docs/MANUAL.md#inherited-table-lookups) · [测试结果](docs/test-report.md#inheritance-adjacency-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#inheritance-adjacency-cost-20261211)

</details>

<details>
<summary>查总表时，不再读到别人的临时表 · 2026-12-11</summary>

读写一张有子表的共享表时，数据库只纳入当前连接创建的临时子表。异常重启后也会清掉已消失临时表的继承关系，不影响永久表。

[使用说明](docs/MANUAL.md#session-local-inheritance) · [测试结果](docs/test-report.md#inherited-session-visibility-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#inherited-session-visibility-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
