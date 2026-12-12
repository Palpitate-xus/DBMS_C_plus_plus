# 更新日志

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

<details>
<summary>按几个指定编号查询时，可以跳过其他记录 · 2026-12-12</summary>

查询几个批次或一段连续批次时，有合适的索引就可以跳过其他批次。即使查询条件重复列出同一批次，每笔订单也只返回一次。

[查询示例](docs/MANUAL.md#batch-orders-page) · [测试结果](docs/test-report.md#select-secondary-keys-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
