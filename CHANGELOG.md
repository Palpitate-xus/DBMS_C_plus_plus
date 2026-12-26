# 更新日志

<details>
<summary>查看查询排序时是否用了磁盘 · 2026-12-26</summary>

运行 `EXPLAIN ANALYZE` 后，可以在更多排序步骤中看出数据是在内存中排好，还是写入了临时文件。查询约束列表时，数据库也减少了重复复制记录的次数。

[查询示例](docs/MANUAL.md#catalog-sort-20261226) · [测试结果](docs/test-report.md#catalog-sort-20261226) · [性能对照](docs/performance-report-2026-10-30.md#catalog-sort-20261226)

</details>

<details>
<summary>可以查询表上的唯一约束 · 2026-12-26</summary>

查询 `pg_constraint` 可以看到普通表上的唯一约束、列顺序和检查时间。用 `pg_get_constraintdef` 可以读出定义，例如 `UNIQUE (region, store)`。

[查询示例](docs/MANUAL.md#unique-catalog-20261226) · [测试结果](docs/test-report.md#unique-catalog-20261226) · [读写耗时](docs/performance-report-2026-10-30.md#unique-catalog-20261226)

</details>

<details>
<summary>可以按名称管理更多唯一约束 · 2026-12-26</summary>

给商品编号加上 `CONSTRAINT sku_code UNIQUE` 后，数据库会记住 `sku_code`，重启后也能按这个名字修改或删除约束。如果在同一笔事务里反复切换约束的检查时间，数据库会复用已经读取的表结构。

[使用示例](docs/MANUAL.md#constraint-names-20261226) · [测试结果](docs/test-report.md#constraint-names-20261226) · [读写耗时](docs/performance-report-2026-10-30.md#constraint-names-20261226)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
