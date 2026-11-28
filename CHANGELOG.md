# 更新日志

<details>
<summary>查询可以一起返回整行数据和计算结果</summary>

比如查订单时，写下 `o.*` 就能取出这笔订单的所有列，再在后面加上算好的金额。现在客户端看到的列名、顺序和实际收到的数据能一一对应。

2026-11-28 · [查询示例](docs/MANUAL.md#table-star-results) · [测试报告](docs/test-report.md#table-star-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-star-cost-20261128)

</details>

<details>
<summary>查金额时，可以先看结果会保留几位小数</summary>

例如，查询把订单金额设为最多五位数字，其中两位是小数。现在用 `psql` 查看结果列，会看到 `numeric(5,2)`，即使没有订单符合条件也是如此。

2026-11-28 · [使用方法](docs/MANUAL.md#numeric-result-digits) · [测试报告](docs/test-report.md#table-cast-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-cast-cost-20261128)

</details>

<details>
<summary>一次计算多个整数的绝对值更快了</summary>

在一条查询里计算 24 个整数常量的绝对值。本机磁盘上测了两轮，耗时从约 24 毫秒降到约 23 毫秒。

2026-11-28 · [测试报告](docs/test-report.md#input-types-20261128) · [性能报告](docs/performance-report-2026-10-30.md#input-type-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
