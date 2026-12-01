# 更新日志

<details>
<summary>只查一页时，排序可以少写临时文件</summary>

如果结果太多，需要分批存到磁盘，数据库会在合并时去掉排在这一页之后的行。返回的内容和顺序不变。

2026-12-01 · [查询示例](docs/MANUAL.md#disk-sort-pages) · [测试结果](docs/test-report.md#disk-sort-page-prefix) · [读取和写入量](docs/performance-report-2026-10-30.md#disk-sort-page-prefix-cost)

</details>

<details>
<summary>内存不够也能给各地区的统计结果排序</summary>

把分表里的订单放在一起统计时，如果排序用的内存不够，数据库会把部分结果暂存到磁盘。只看一小页而且内存够用时，排序不需要写临时文件。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-group-sort-work-mem) · [测试结果](docs/test-report.md#inherited-group-spill-dec01) · [内存和耗时](docs/performance-report-2026-10-30.md#inherited-group-spill-cost)

</details>

<details>
<summary>各地区的订单统计可以排在总计前面</summary>

没填地区的订单可以单独列出，也会计入总数。按页查看时，整份结果仍然先列各地区的统计，最后列总计。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-order-rollups) · [测试结果](docs/test-report.md#inherited-rollup-order-dec01) · [排序测试](docs/performance-report-2026-10-30.md#inherited-rollup-page-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
