# 更新日志

<details>
<summary>输入日期和时区后，数据库能识别夏令时 · 2026-12-12</summary>

同样是纽约早上 8 点半，数据库会根据日期判断是否采用夏令时。写入后，即使切换时区，仍能读回原来的时间和偏移。

[查看示例](docs/MANUAL.md#timetz-zones) · [测试结果](docs/test-report.md#timetz-zones-20261212) · [查询耗时](docs/performance-report-2026-10-30.md#timetz-zones-cost-20261212)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
