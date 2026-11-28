# 更新日志

<details>
<summary>删掉一列后，其他列的编号不变</summary>

比如订单表有三列。删掉第 2 列“备注”后，“金额”的编号仍是 3。再加回“备注”，它的编号是 4。

2026-11-28 · [SQL 示例](docs/MANUAL.md#dropped-column-numbers) · [测试报告](docs/test-report.md#dropped-columns-20261128) · [性能报告](docs/performance-report-2026-10-30.md#dropped-columns-cost-20261128)

</details>

<details>
<summary>查询订单时，可以在所有列后面加上计算结果</summary>

用 `o.*` 取出订单的全部列，再附上一列保留两位小数的金额。结果会按你写的顺序显示。

2026-11-28 · [查询示例](docs/MANUAL.md#table-star-results) · [测试报告](docs/test-report.md#table-star-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-star-cost-20261128)

</details>

<details>
<summary>执行查询前，可以查看金额会保留几位小数</summary>

在 `psql` 里写好查询，先别加分号，另起一行输入 `\gdesc`。如果金额列显示 `numeric(5,2)`，就表示它保留两位小数。

2026-11-28 · [使用方法](docs/MANUAL.md#numeric-result-digits) · [测试报告](docs/test-report.md#table-cast-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-cast-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
