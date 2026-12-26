# 更新日志

<details>
<summary>插入失败时能看出哪个编号重复了 · 2026-12-26</summary>

如果商品编号和条码都要求唯一，应用现在可以从插入错误中读出哪条规则发生了冲突。没有权限查看相关列的用户看不到具体的重复值。

[使用示例](docs/MANUAL.md#insert-errors-20261226) · [测试结果](docs/test-report.md#insert-errors-20261226) · [性能对照](docs/performance-report-2026-10-30.md#insert-errors-20261226)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
