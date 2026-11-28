# 更新日志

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

<details>
<summary>一条查询里算 24 次绝对值，快了约 1 毫秒</summary>

这条查询把整数 `-7` 写了 24 次，分别求绝对值。在本机磁盘上测了两轮，新版耗时分别为 22.7 和 23.2 毫秒。

2026-11-28 · [测试报告](docs/test-report.md#input-types-20261128) · [性能报告](docs/performance-report-2026-10-30.md#input-type-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
