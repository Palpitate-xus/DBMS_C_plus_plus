# 更新日志

<details>
<summary>可以查看一份清单实际读了几行</summary>

例如，跳过清单的第一行再取一行，报告会显示读了两行、返回一行。

2026-11-28 · [使用方法](docs/MANUAL.md#explain-values) · [测试报告](docs/test-report.md#explain-values-20261128) · [性能报告](docs/performance-report-2026-10-30.md#explain-values-cost-20261128)

</details>

<details>
<summary>从长清单里取第一行更快了</summary>

在一次 2,048 行的测试中，只取第一行的典型耗时从约 0.30 秒降到 0.19 秒。

2026-11-28 · [使用方法](docs/MANUAL.md#literal-values-limit) · [测试报告](docs/test-report.md#literal-values-limit-20261128) · [性能报告](docs/performance-report-2026-10-30.md#literal-values-limit-cost-20261128)

</details>

<details>
<summary>直接列出一大批名称更快了</summary>

例如，把许多商品名直接写在一条 `VALUES` 语句里，返回整份清单所需的时间更短了。

2026-11-28 · [使用方法](docs/MANUAL.md#standalone-values) · [测试报告](docs/test-report.md#values-text-literals-20261128) · [性能报告](docs/performance-report-2026-10-30.md#values-text-literals-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
