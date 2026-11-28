# 更新日志

<details>
<summary>可以用多个字段一起查找</summary>

例如，用商品编号和仓库编号一起查，只有两个编号都对得上才算匹配。

2026-11-28 · [使用方法](docs/MANUAL.md#row-subquery) · [测试报告](docs/test-report.md#row-subquery-20261128) · [性能报告](docs/performance-report-2026-10-30.md#row-subquery-cost-20261128)

</details>

<details>
<summary>可以用 TABLE 检查表里有没有记录</summary>

用 `EXISTS (TABLE stock)` 可以判断库存表里有没有数据。也能用 `TABLE` 查看之前保存的查询结果。

2026-11-28 · [使用方法](docs/MANUAL.md#table-query) · [测试报告](docs/test-report.md#table-query-expressions-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-query-expressions-cost-20261128)

</details>

<details>
<summary>一条命令查看整张表</summary>

输入 `TABLE stock;` 就能查看库存表里的数据。

2026-11-28 · [使用方法](docs/MANUAL.md#table-query) · [测试报告](docs/test-report.md#table-query-root-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-query-root-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
