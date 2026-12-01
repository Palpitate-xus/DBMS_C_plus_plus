# 更新日志

<details>
<summary>可以从总表更新或删除子表里的记录</summary>

例如，在订单总表上修改一笔订单，就算它存在地区子表里也能找到。只想改总表时，可以加 `ONLY`。

2026-12-01 · [操作示例](docs/MANUAL.md#update-and-delete-inherited-records) · [测试结果](docs/test-report.md#inherited-table-writes-20261201) · [耗时对照](docs/performance-report-2026-10-30.md#inherited-table-write-cost-20261201)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
