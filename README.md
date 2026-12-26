# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>一张表可以有超过 30 个外键 · 2026-12-26</summary>

导入有很多关联关系的表时，第 31 个外键和第 31 个唯一约束都可以正常创建。复合主键、唯一键和外键最多可以包含 32 列。不同模式有同名外键时，指定模式就能单独改变它的检查时间。

[使用示例](docs/MANUAL.md#fk-count-20261226) · [升级与恢复测试](docs/test-report.md#fk-count-20261226) · [读写耗时](docs/performance-report-2026-10-30.md#fk-count-20261226)

</details>

<details>
<summary>查看外键如何比较两张表的列 · 2026-12-26</summary>

现在可以查询外键每一对列使用的比较运算符。如果父表用 `regclass` 或 `regtype` 保存表或类型的编号，子表也能用整数引用它。另修复了恢复备份时管理员偶尔无法查看任务状态的问题。

[使用示例](docs/MANUAL.md#fk-operators-20261226) · [测试结果](docs/test-report.md#fk-operators-20261226) · [查询耗时](docs/performance-report-2026-10-30.md#fk-operators-20261226)

</details>

<details>
<summary>整数外键可以引用对象编号 · 2026-12-26</summary>

导入 PostgreSQL 表时，如果父表用 `oid` 保存对象编号，子表可以用三种整数类型引用它。手册说明了负数的含义，以及父表编号改变时子表会怎样更新。

[使用示例](docs/MANUAL.md#fk-oid-20261226) · [测试结果](docs/test-report.md#fk-oid-20261226) · [检查耗时](docs/performance-report-2026-10-30.md#fk-oid-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
