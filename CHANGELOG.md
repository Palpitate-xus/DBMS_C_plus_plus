# 更新日志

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

<details>
<summary>内容相同的两条记录可以分别更新</summary>

批量更新时，即使两条记录的商品、数量和备注都相同，也能给它们各自分配编号。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-unkeyed-target-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
