# 更新日志

<details>
<summary>插入时更快发现重复编号 · 2026-12-26</summary>

商品编号、条码等多列都要求唯一时，数据库可以一起检查。若前几个编号已被占用，数据库可以提前报错，减少为其他列加锁的次数。

[使用示例](docs/MANUAL.md#unique-insert-20261226) · [并发和恢复测试](docs/test-report.md#early-unique-20261226) · [性能对照](docs/performance-report-2026-10-30.md#early-unique-20261226)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
