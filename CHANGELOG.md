# 更新日志

<details>
<summary>成组的数据也能按数字大小排序 · 2026-12-10</summary>

把商品编号和备注一起排序时，先比较编号，例如 `2` 排在 `10` 前面。编号相同才比较备注，没填的备注排在已填的后面。

[使用示例](docs/MANUAL.md#compare-composite-fields) · [测试结果](docs/test-report.md#composite-comparison-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-comparison-cost-20261210)

</details>

<details>
<summary>查询可以把一组值拆成多列 · 2026-12-10</summary>

如果商品编号和备注已经放在一起，可以用 `.*` 把它们拆成两列，也可以加上发货状态组成新的一组，不用逐项重写。

[使用示例](docs/MANUAL.md#expand-fields-in-values-and-row) · [测试结果](docs/test-report.md#composite-list-expansion-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-list-expansion-cost-20261210)

</details>

<details>
<summary>把函数返回的一组值显示成多列 · 2026-12-10</summary>

把函数调用括起来，再写 `.*`，商品编号和备注就能各占一列。直接用 `ROW(...)` 组合的数据也可以这样展开。

[使用示例](docs/MANUAL.md#expand-composite-fields) · [测试结果](docs/test-report.md#composite-expansion-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-expansion-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
