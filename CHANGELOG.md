# 更新日志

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

<details>
<summary>可以从合并后的清单里找记录</summary>

例如，先合并两个仓库的库存，再按商品编号查它在各仓库的库存。

2026-11-28 · [使用方法](docs/MANUAL.md#derived-set-query) · [测试报告](docs/test-report.md#derived-set-query-20261128) · [性能报告](docs/performance-report-2026-10-30.md#derived-set-query-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
