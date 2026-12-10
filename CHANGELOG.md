# 更新日志

<details>
<summary>一组数据里的数字按大小排序 · 2026-12-10</summary>

如果一组数据里有商品编号和备注，查询会先按数字大小比较编号，例如 `2` 排在 `10` 前面。编号相同时再比较备注，没填的备注排在有内容的备注之后。

[使用示例](docs/MANUAL.md#compare-composite-fields) · [测试结果](docs/test-report.md#composite-comparison-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-comparison-cost-20261210)

</details>

<details>
<summary>写查询时，可以把一组值拆开再使用 · 2026-12-10</summary>

例如，商品编号和备注已经放在一起。现在用 `.*` 就能把它们拆开，放进手写的查询结果，也可以再加上发货状态，组成一组新的值。

[使用示例](docs/MANUAL.md#expand-fields-in-values-and-row) · [测试结果](docs/test-report.md#composite-list-expansion-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-list-expansion-cost-20261210)

</details>

<details>
<summary>把函数返回的一组值显示成多列 · 2026-12-10</summary>

把函数调用括起来，再写 `.*`，商品编号和备注就能各占一列。直接用 `ROW(...)` 组合的数据也可以这样展开。

[使用示例](docs/MANUAL.md#expand-composite-fields) · [测试结果](docs/test-report.md#composite-expansion-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-expansion-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
