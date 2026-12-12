# 更新日志

<details>
<summary>按编号翻页时，凑够一页就能跳过后面的批次 · 2026-12-12</summary>

用批次编号索引翻页时，数据库会先筛选订单。凑够一页后，会读完这一批再排序，避免漏掉件数更多或并列的订单。

[查询示例](docs/MANUAL.md#batch-ordered-page) · [测试结果](docs/test-report.md#ordered-secondary-page-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

</details>

<details>
<summary>按几个编号查询时，排序和翻页更快了 · 2026-12-12</summary>

查几个批次或一段连续批次时，有合适的索引就可以跳过其他批次。即使同一批次在查询条件里出现多次，每笔订单也只返回一次。

[查询示例](docs/MANUAL.md#batch-orders-page) · [测试结果](docs/test-report.md#select-secondary-keys-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

</details>

<details>
<summary>一次做多项统计时，同一条记录只读一次 · 2026-12-12</summary>

可以用批次索引查找需要统计的订单。两项统计各自选择批次时，重叠的批次只需读取一次，每项统计仍按自己的条件计算。

[示例](docs/MANUAL.md#batch-totals) · [测试结果](docs/test-report.md#aggregate-secondary-keys-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
