# 更新日志

<details>
<summary>按编号范围汇总时，可以少读数据 · 2026-12-12</summary>

按唯一编号汇总时，可以先读取指定编号范围内的记录，再判断每组金额是否达标。查询可以返回所有匹配结果，也可以按金额排序后只取前几条。

按合计取排名靠前的分组时，可以把最后一名的并列结果一并返回。

[查询示例](docs/MANUAL.md#group-range-with-ties) · [测试结果](docs/test-report.md#grouped-index-range-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

</details>

<details>
<summary>按编号查前几条汇总结果更快了 · 2026-12-12</summary>

按唯一编号汇总并排序时，即使在汇总后限定编号范围，数据库也可以从范围起点读够所需的结果就停。若还要求总金额达到某个数，数据库可以先跳过编号不符合的行，再核算金额。

[测试结果](docs/test-report.md#grouped-integer-having-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-integer-having-cost-20261212)

</details>

<details>
<summary>汇总后可以按是否付款筛选 · 2026-12-12</summary>

例如，按订单是否已付款分组后，可以只统计已付款的订单。直接用付款状态作条件时，数据库可以先排除其他订单，再计算合计。

[测试结果](docs/test-report.md#grouped-boolean-having-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-boolean-having-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
