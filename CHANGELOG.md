# 更新日志

<details>
<summary>两张表连起来，也能直接算小计 · 2026-12-11</summary>

把订单和商品连起来，就能在同一条查询里按商品类别算小计和总计。以前需要先把连接结果单独整理出来再统计。

[使用说明](docs/MANUAL.md#group-joined-rows) · [测试结果](docs/test-report.md#composed-grouping-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#composed-grouping-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
