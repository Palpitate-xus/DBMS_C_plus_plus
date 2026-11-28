# 更新日志

<details>
<summary>许多列都用默认值时，插入一行更快了</summary>

在一张有 512 列、每列默认值都是 7 的表里插入一行，本机两轮测试中，旧版用了 353 到 382 毫秒，新版约 29 毫秒。只有一列时，两版耗时接近。

2026-11-28 · [使用示例](docs/MANUAL.md#literal-column-defaults) · [测试报告](docs/test-report.md#literal-default-rows-20261128) · [性能报告](docs/performance-report-2026-10-30.md#literal-default-cost-20261128)

</details>

<details>
<summary>删掉最后一列，表里的行还在</summary>

一张表原来有两行，删掉最后一列后，再插入一行，`COUNT(*)` 就会数出三行。这些行也可以删除，或在提交前用 `ROLLBACK` 撤销删除。

2026-11-28 · [使用示例](docs/MANUAL.md#zero-column-writes) · [测试报告](docs/test-report.md#zero-column-writes-20261128) · [性能报告](docs/performance-report-2026-10-30.md#zero-column-write-cost-20261128)

</details>

<details>
<summary>删掉一列，其他列保留原来的编号</summary>

订单表的第 2 列是“备注”，第 3 列是“金额”。删掉“备注”，“金额”仍是第 3 列。以后再添加“备注”，它会排在第 4 列。

2026-11-28 · [SQL 示例](docs/MANUAL.md#dropped-column-numbers) · [测试报告](docs/test-report.md#dropped-columns-20261128) · [性能报告](docs/performance-report-2026-10-30.md#dropped-columns-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
