# 更新日志

<details>
<summary>删掉一列后，其他列保留原来的编号</summary>

假设订单号、备注和金额原来是第 1、2、3 列。删掉备注后，客户端仍能认出金额是第 3 列。以后再加一列叫“备注”，它会得到新编号。

2026-11-28 · [SQL 示例](docs/MANUAL.md#dropped-column-numbers) · [测试报告](docs/test-report.md#dropped-columns-20261128) · [性能报告](docs/performance-report-2026-10-30.md#dropped-columns-cost-20261128)

</details>

<details>
<summary>一条查询可以列出订单明细，再附上计算结果</summary>

假设订单表里有订单号和金额。一次取出所有列时，还可以在末尾加一列保留两位小数的金额。现在显示的列名和每行的数据顺序一致。

2026-11-28 · [查询示例](docs/MANUAL.md#table-star-results) · [测试报告](docs/test-report.md#table-star-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-star-cost-20261128)

</details>

<details>
<summary>查订单前，可以先看金额会保留几位小数</summary>

在 `psql` 里写好查询后，输入 `\gdesc` 就能查看每一列的名称和类型。比如金额列显示 `numeric(5,2)`，表示最多五位数字，其中两位是小数。即使查不到订单，也能看到这个说明。

2026-11-28 · [使用方法](docs/MANUAL.md#numeric-result-digits) · [测试报告](docs/test-report.md#table-cast-20261128) · [性能报告](docs/performance-report-2026-10-30.md#table-cast-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
