# 更新日志

<details>
<summary>默认值引用了其他列，建表时就会报错</summary>

例如，订单金额取决于数量和单价。把“数量 × 单价”写成金额的默认值，数据库会拒绝建表或改表。把金额定义成计算列，插入 3 件、单价 7 元的订单，就能自动算出 21 元。

2026-11-28 · [订单示例](docs/MANUAL.md#column-default-inputs) · [测试报告](docs/test-report.md#column-default-rules-20261128) · [建表耗时](docs/performance-report-2026-10-30.md#column-default-ddl-cost-20261128)

</details>

<details>
<summary>一次填入几百个默认值更快了</summary>

在一张有 512 列的表里，每列默认填 7 时，上次测得插入一行约需 29 毫秒。这次每列改用算式 `3+4` 时，插入一行从 366–379 毫秒降到 35–38 毫秒。两组数据都在本机磁盘上测得。

2026-11-28 · [使用示例](docs/MANUAL.md#expression-defaults) · [算式默认值耗时](docs/performance-report-2026-10-30.md#expression-default-cost-20261128) · [固定默认值耗时](docs/performance-report-2026-10-30.md#literal-default-cost-20261128)

</details>

<details>
<summary>名为“*”的列也能用来计算和检查数据</summary>

如果一列的名字就是星号，现在可以给它加上双引号，写 `"*"+1`。这一列填 7，计算列就会存入 8。也可以写 `CHECK ("*" > 0)`，阻止写入零或负数。

2026-11-28 · [使用示例](docs/MANUAL.md#expression-defaults) · [测试报告](docs/test-report.md#expression-inputs-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
