# 更新日志

<details>
<summary>按编号修改数据时少读无关记录</summary>

例如，带有 `WITH` 的订单更新也能按编号范围找到要改的行。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#bound-mutation-key-20261128) · [性能报告](docs/performance-report-2026-10-30.md#bound-mutation-key-cost-20261128)

</details>

<details>
<summary>可以分别查看总耗时和每步耗时</summary>

例如，查订单时可以只看总耗时和行数。

2026-11-28 · [使用方法](docs/MANUAL.md#explain-summary) · [测试报告](docs/test-report.md#explain-summary-20261128) · [性能报告](docs/performance-report-2026-10-30.md#explain-summary-cost-20261128)

</details>

<details>
<summary>只看查询行数时可以省去计时</summary>

例如，筛选订单时，可以只看每一步还剩多少行。

2026-11-28 · [使用方法](docs/MANUAL.md#explain-timing) · [测试报告](docs/test-report.md#explain-timing-20261128) · [性能报告](docs/performance-report-2026-10-30.md#explain-timing-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
