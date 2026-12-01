# 更新日志

<details>
<summary>一次删除多行时，少写一些恢复日志</summary>

例如，一次删除一批旧订单时，如果多笔订单存在同一个数据页，数据库可以把这一页的改动合在一起记录。撤销和重启后仍能恢复到正确的结果。

2026-12-01 · [故障和重启测试](docs/test-report.md#heap-delete-page-batch-20261201) · [日志量和耗时](docs/performance-report-2026-10-30.md#heap-delete-page-batch-cost-20261201)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
