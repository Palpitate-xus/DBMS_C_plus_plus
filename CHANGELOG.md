# 更新日志

<details>
<summary>直接写出的数据可以包含数组</summary>

例如，用一条 `VALUES` 语句返回商品编号和各仓库的库存数量。

2026-11-28 · [使用方法](docs/MANUAL.md#standalone-values) · [测试报告](docs/test-report.md#standalone-values-20261128) · [性能报告](docs/performance-report-2026-10-30.md#standalone-values-cost-20261128)

</details>

<details>
<summary>按名称排序更快了</summary>

在一组测试中，把 2,048 行文字排好序，耗时从约 0.52 秒降到 0.05 秒。

2026-11-28 · [测试报告](docs/test-report.md#text-sort-comparison-20261128) · [性能报告](docs/performance-report-2026-10-30.md#text-sort-comparison-cost-20261128)

</details>

<details>
<summary>合并清单时，可以指定名称的排列方式</summary>

例如，合并两份商品清单时，可以让大写字母开头的名称排在前面，先显示 `Zebra`，再显示 `apple`。

2026-11-28 · [使用方法](docs/MANUAL.md#set-collation) · [测试报告](docs/test-report.md#set-collation-20261128) · [性能报告](docs/performance-report-2026-10-30.md#set-collation-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
