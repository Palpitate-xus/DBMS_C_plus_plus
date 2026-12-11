# 更新日志

<details>
<summary>合并库存时可直接更新各仓库的记录 · 2026-12-11</summary>

总库存表和各仓库的子表可以一起匹配。已有商品在原来的表里更新或删除，新商品写进总表。也可以只匹配总表。

[用法示例](docs/MANUAL.md#merge-update-warehouse-tables) · [测试结果](docs/test-report.md#merge-inherited-target-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-inherited-target-cost-20261211)

</details>

<details>
<summary>一次合并各仓库的库存 · 2026-12-11</summary>

各仓库用子表存库存时，合并命令写一次父表名，就能处理各仓库的记录。按仓库和商品等多个编号匹配时，数据库也能更快找到要更新的记录。

[用法示例](docs/MANUAL.md#merge-inherited-inventory) · [测试结果](docs/test-report.md#merge-inherited-source-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

</details>

<details>
<summary>一次导入多笔新订单更快 · 2026-12-11</summary>

给未发货订单建好查重索引后，一次导入多笔新订单时，数据库可以用这份索引检查每个新编号。用 SQL 一次写入多笔，或从客户端批量导入，都能受益。

[用法示例](docs/MANUAL.md#partial-unique-batch-inserts) · [测试结果](docs/test-report.md#partial-unique-batch-inserts-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
