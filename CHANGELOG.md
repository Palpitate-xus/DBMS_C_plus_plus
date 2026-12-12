# 更新日志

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

<details>
<summary>按编号范围汇总时，可以少读数据 · 2026-12-12</summary>

按唯一编号汇总时，可以先读取指定编号范围内的记录，再判断每组金额是否达标。查询可以返回所有匹配结果，也可以按金额排序后只取前几条。

按合计取排名靠前的分组时，可以把最后一名的并列结果一并返回。

[查询示例](docs/MANUAL.md#group-range-with-ties) · [测试结果](docs/test-report.md#grouped-index-range-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
