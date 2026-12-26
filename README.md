# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>整数外键可以引用对象编号 · 2026-12-26</summary>

导入 PostgreSQL 表时，如果父表用 `oid` 保存对象编号，子表可以用三种整数类型引用它。手册说明了负数的含义，以及父表编号改变时子表会怎样更新。

[使用示例](docs/MANUAL.md#fk-oid-20261226) · [测试结果](docs/test-report.md#fk-oid-20261226) · [检查耗时](docs/performance-report-2026-10-30.md#fk-oid-20261226)

</details>

<details>
<summary>建表时检查外键类型，写入时更快查找关联记录 · 2026-12-26</summary>

商品编号是整数时，订单明细可以用另一种整数类型引用它。把小数列用作这个外键，数据库会在建表时提示类型不匹配。写入或修改订单明细时，数据库也能更快检查商品编号是否存在。

[使用示例](docs/MANUAL.md#fk-parent-20261226) · [测试结果](docs/test-report.md#fk-parent-20261226) · [检查耗时](docs/performance-report-2026-10-30.md#fk-parent-20261226)

</details>

<details>
<summary>更快检查要删除的记录是否还在使用 · 2026-12-26</summary>

删除团队或修改团队编号时，数据库会检查是否还有任务属于这个团队。现在可以利用任务表上已有的复合索引。找到一条有效引用，就能拒绝这次操作。

[使用示例](docs/MANUAL.md#fk-probes-20261226) · [测试结果](docs/test-report.md#fk-probes-20261226) · [检查耗时](docs/performance-report-2026-10-30.md#fk-probes-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
