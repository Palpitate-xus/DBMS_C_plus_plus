# 更新日志

<details>
<summary>合并后，可以一次取回来源的所有列</summary>

例如同步库存时，可以在结果里同时看到补货单的编号、数量和备注。

`RETURNING *` 现在会先列出来源，再列出目标。如果只需要目标列，可以写 `RETURNING t.*`，其中 `t` 是目标表的别名。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-returning-star-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-returning-star-cost-20261128)

</details>

<details>
<summary>按编号合并时，可以跳过无关记录的正文</summary>

即使没有编号索引，数据库也能先读编号，只展开可能匹配的记录里的长文本。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-heap-filter-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

</details>

<details>
<summary>按编号合并少量记录时，可以用普通索引查找</summary>

例如给仓库表里几件商品补库存，有编号索引时，可以直接找出这几件商品的记录。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-secondary-keys-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
