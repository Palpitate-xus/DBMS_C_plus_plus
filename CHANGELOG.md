# 更新日志

<details>
<summary>直接写出的数据支持只读写法</summary>

例如，列出几项库存数量时，可以在句尾加 `FOR READ ONLY`。给这些行加锁会报错。

2026-11-28 · [使用方法](docs/MANUAL.md#values-functions-and-locking) · [测试报告](docs/test-report.md#values-placement-20261128) · [性能报告](docs/performance-report-2026-10-30.md#values-placement-cost-20261128)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
