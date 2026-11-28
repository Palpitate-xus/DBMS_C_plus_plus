# 更新日志

<details>
<summary>可以先从两组里各挑一条记录，再合并</summary>

例如，先从两个仓库各找出库存最多的一件商品，再合并结果。

2026-11-28 · [使用方法](docs/MANUAL.md#parenthesized-subquery) · [测试报告](docs/test-report.md#parenthesized-subquery-20261128) · [性能报告](docs/performance-report-2026-10-30.md#parenthesized-subquery-cost-20261128)

</details>

<details>
<summary>可以同时比较一条记录里的两个编号</summary>

例如，把商品编号和仓库编号一起与查出来的一条记录比较。查到多条记录时会报错。

2026-11-28 · [使用方法](docs/MANUAL.md#row-subquery) · [测试报告](docs/test-report.md#direct-row-subquery-20261128) · [性能报告](docs/performance-report-2026-10-30.md#direct-row-subquery-cost-20261128)

</details>

<details>
<summary>按多个编号一起查找更快</summary>

测试中，按商品编号和仓库编号一起查找时，如果匹配项在表的最后一行，或者没有匹配项，查询都更快了。

2026-11-28 · [测试报告](docs/test-report.md#prepared-integer-comparison-20261128) · [性能报告](docs/performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
