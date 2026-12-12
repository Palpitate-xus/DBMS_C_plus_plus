# 更新日志

<details>
<summary>一次查询可以更快地统计多批订单 · 2026-12-12</summary>

可以用批次索引查找需要统计的订单。两项统计各自选择批次时，重叠的批次只需读取一次，每项统计仍按自己的条件计算。

[示例](docs/MANUAL.md#batch-totals) · [测试结果](docs/test-report.md#aggregate-secondary-keys-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

</details>

<details>
<summary>汇总少数批次时，可以直接从索引找记录 · 2026-12-12</summary>

按有索引的整数批次编号汇总时，可以直接查找指定的几个编号，也可以查找一小段连续编号。同一批次里的多条记录都会计入合计。

[测试结果](docs/test-report.md#grouped-secondary-keys-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-secondary-keys-cost-20261212)

</details>

<details>
<summary>汇总指定批次时，可以跳过其他批次的长备注 · 2026-12-12</summary>

按整数编号分组时，可以在扫描中先排除其他批次，再读取符合条件的长备注。编号可以重复，也可以为空。

[测试结果](docs/test-report.md#grouped-heap-filter-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-heap-filter-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
