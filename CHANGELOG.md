# 更新日志

<details>
<summary>只看一页时，排序少写临时文件</summary>

例如，按价格排序只取前 20 件商品。如果排序需要用磁盘，数据库会少写一些排在后面的商品。查到的商品和顺序不变。

2026-12-01 · [查询示例](docs/MANUAL.md#disk-sort-pages) · [测试结果](docs/test-report.md#disk-sort-page-prefix) · [读取和写入量](docs/performance-report-2026-10-30.md#disk-sort-page-prefix-cost)

</details>

<details>
<summary>内存不够时，也能对分组统计结果排序</summary>

例如，把订单总表和各地区的子表放在一起统计，再给各地区的结果排序。如果内存放不下，数据库会把部分结果暂存到磁盘，再继续排序。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-group-sort-work-mem) · [测试结果](docs/test-report.md#inherited-group-spill-dec01) · [内存和耗时](docs/performance-report-2026-10-30.md#inherited-group-spill-cost)

</details>

<details>
<summary>可以把各组小计排在总计前面</summary>

例如，先列出各地区的订单数，再列一行总计。没填地区的订单也可以单独列出，仍会计入总数。

2026-12-01 · [查询示例](docs/MANUAL.md#inherited-order-rollups) · [测试结果](docs/test-report.md#inherited-rollup-order-dec01) · [排序测试](docs/performance-report-2026-10-30.md#inherited-rollup-page-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
