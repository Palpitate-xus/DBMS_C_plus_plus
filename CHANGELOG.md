# 更新日志

<details>
<summary>从一长串数据里取一行更快了</summary>

例如，用 `LIMIT 1` 从一串商品编号、名称和状态里只取第一行。

2026-11-28 · [使用方法](docs/MANUAL.md#literal-values-limit) · [测试报告](docs/test-report.md#literal-values-limit-20261128) · [性能报告](docs/performance-report-2026-10-30.md#literal-values-limit-cost-20261128)

</details>

<details>
<summary>一次列出很多名称更快了</summary>

例如，用一条 `VALUES` 列出一批商品名称，数据库会直接使用已经读出的文字。

2026-11-28 · [使用方法](docs/MANUAL.md#standalone-values) · [测试报告](docs/test-report.md#values-text-literals-20261128) · [性能报告](docs/performance-report-2026-10-30.md#values-text-literals-cost-20261128)

</details>

<details>
<summary>直接写出的数据支持只读写法</summary>

例如，列出几项库存数量时，可以在句尾加 `FOR READ ONLY`。给这些行加锁会报错。

2026-11-28 · [使用方法](docs/MANUAL.md#values-functions-and-locking) · [测试报告](docs/test-report.md#values-placement-20261128) · [性能报告](docs/performance-report-2026-10-30.md#values-placement-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
