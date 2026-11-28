# 更新日志

<details>
<summary>可以同时比较一条记录的多个字段</summary>

例如，把商品编号和仓库编号一起与查询得到的一条记录比较。查询返回多条记录时会报错。

2026-11-28 · [使用方法](docs/MANUAL.md#row-subquery) · [测试报告](docs/test-report.md#direct-row-subquery-20261128) · [性能报告](docs/performance-report-2026-10-30.md#direct-row-subquery-cost-20261128)

</details>

<details>
<summary>多列查找可以更快</summary>

按商品编号和仓库编号一起查找时，数据库可以直接比较整数。测试中，找到末行和找不到匹配所用的时间都缩短了。

2026-11-28 · [测试报告](docs/test-report.md#prepared-integer-comparison-20261128) · [性能报告](docs/performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

</details>

<details>
<summary>可以用多个字段一起查找</summary>

例如，用商品编号和仓库编号一起查，只有两个编号都对得上才算匹配。

2026-11-28 · [使用方法](docs/MANUAL.md#row-subquery) · [测试报告](docs/test-report.md#row-subquery-20261128) · [性能报告](docs/performance-report-2026-10-30.md#row-subquery-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
