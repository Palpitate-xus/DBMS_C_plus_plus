# 更新日志

<details>
<summary>修复了数组写入和联表查询中的错误 · 2026-12-12</summary>

联表查询现在能返回 `ARRAY[a.id, b.id]`，没有匹配行时会保留空值。插入或更新定长字符数组、位串数组时，数据库会按列定义检查每个元素。旧数据不会自动改写。

[测试结果和已知问题](docs/test-report.md#regression-20261212)

</details>

<details>
<summary>编号不连续时，查找下一条记录更快了 · 2026-12-12</summary>

按编号从小到大或从大到小找订单时，新索引可以直接找到下一个有订单的批次。旧索引仍可用，重建后也能跳过空缺的编号。

[如何重建索引](docs/MANUAL.md#batch-gaps) · [测试结果](docs/test-report.md#signed-secondary-range-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

</details>

<details>
<summary>按编号翻页时，可以少读后面的数据 · 2026-12-12</summary>

数据库会先筛选订单。凑够一页后，还会读完这一批再排序，避免漏掉件数更多或并列的订单。

[查询示例](docs/MANUAL.md#batch-ordered-page) · [测试结果](docs/test-report.md#ordered-secondary-page-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
