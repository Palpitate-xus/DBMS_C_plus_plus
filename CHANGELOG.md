# 更新日志

<details>
<summary>重复运行加列命令，跳过已有列更快了</summary>

给订单表添加“数量”时，如果这列已经有了，命令会跳过它，保留原来的默认值。本机两轮磁盘测试中，这一步从约 61–93 毫秒降到了 7–12 毫秒。

2026-11-28 · [SQL 示例](docs/MANUAL.md#skip-existing-column) · [性能报告](docs/performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

</details>

<details>
<summary>默认值用到了同一行的其他列，建表时就会报错</summary>

订单金额要用数量乘以单价。把这个算式写成默认值，建表时会报错。写成计算列后，插入 3 件、单价 7 元的订单，金额就会自动填入 21 元。

2026-11-28 · [订单示例](docs/MANUAL.md#column-default-inputs) · [测试报告](docs/test-report.md#column-default-rules-20261128) · [建表耗时](docs/performance-report-2026-10-30.md#column-default-ddl-cost-20261128)

</details>

<details>
<summary>在有几百列的表里，用默认值插入一行更快了</summary>

在一张有 512 列的表里，每列都用算式 3 + 4 填入默认值。本机磁盘测试中，插入一行从 366–379 毫秒降到了 35–38 毫秒。

2026-11-28 · [使用示例](docs/MANUAL.md#expression-defaults) · [算式默认值耗时](docs/performance-report-2026-10-30.md#expression-default-cost-20261128) · [固定默认值耗时](docs/performance-report-2026-10-30.md#literal-default-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
