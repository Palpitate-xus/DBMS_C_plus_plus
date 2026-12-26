# 更新日志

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

<details>
<summary>一张表可以有超过 30 个外键 · 2026-12-26</summary>

导入有很多关联关系的表时，第 31 个外键和第 31 个唯一约束都可以正常创建。复合主键、唯一键和外键最多可以包含 32 列。不同模式有同名外键时，指定模式就能单独改变它的检查时间。

[使用示例](docs/MANUAL.md#fk-count-20261226) · [升级与恢复测试](docs/test-report.md#fk-count-20261226) · [读写耗时](docs/performance-report-2026-10-30.md#fk-count-20261226)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
