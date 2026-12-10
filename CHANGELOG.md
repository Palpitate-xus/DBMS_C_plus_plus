# 更新日志

<details>
<summary>把函数返回的一组值显示成多列 · 2026-12-10</summary>

把函数调用括起来，再写 `.*`，商品编号和备注就能各占一列。直接用 `ROW(...)` 组合的数据也可以这样展开。

[使用示例](docs/MANUAL.md#expand-composite-fields) · [测试结果](docs/test-report.md#composite-expansion-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-expansion-cost-20261210)

</details>

<details>
<summary>直接读取函数返回的一个字段 · 2026-12-10</summary>

如果函数同时返回商品编号和备注，把函数调用括起来，再写 `.item_id` 就能只取编号。带空格的字段名可以用双引号括起来。

[使用示例](docs/MANUAL.md#read-composite-field) · [测试结果](docs/test-report.md#composite-field-read-20261210) · [查询耗时](docs/performance-report-2026-10-30.md#composite-field-cost-20261210)

</details>

<details>
<summary>把几个值一起传给 SQL 函数 · 2026-12-10</summary>

例如，把商品编号 `7` 和备注「已发货」放在一起。用 `ROW(...)` 组合这两项，再转成自己定义的类型。SQL 函数可以一起接收或返回它们。备注没填和备注是空字符串，仍然是两回事。

[使用方法](docs/MANUAL.md#composite-function-declaration) · [测试结果](docs/test-report.md#named-row-values-20261210) · [耗时对照](docs/performance-report-2026-10-30.md#named-row-value-cost-20261210)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
