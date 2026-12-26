# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>查询时减少重复读取表结构 · 2026-12-26</summary>

一条查询在准备和执行时，可能多次用到同一张表的列信息。现在数据库可以省去一部分重复检查。也可以查出普通表的主键和外键会不会被子表继承。

[查询示例](docs/MANUAL.md#catalog-lookup-20261226) · [测试结果](docs/test-report.md#catalog-lookup-20261226) · [查询耗时](docs/performance-report-2026-10-30.md#catalog-lookup-20261226)

</details>

<details>
<summary>复合外键可以要求一组编号同时填写或同时留空 · 2026-12-26</summary>

任务可以暂时不分配。如果要分配，可以用 `MATCH FULL` 要求团队编号和成员编号一起填写。添加或修改关联时，数据库也会利用已有的复合主键索引查找目标行。

[使用示例](docs/MANUAL.md#fk-match-20261226) · [测试结果](docs/test-report.md#fk-match-20261226) · [操作耗时](docs/performance-report-2026-10-30.md#fk-match-20261226)

</details>

<details>
<summary>删除成员时，可以只清空任务负责人，保留所属团队 · 2026-12-26</summary>

如果团队编号和负责人编号一起组成外键，现在可以用 `ON DELETE SET NULL (assignee)` 只清空负责人。也可以给指定列填入默认值。

[完整例子](docs/MANUAL.md#fk-delete-columns-20261226) · [测试结果](docs/test-report.md#fk-delete-columns-20261226) · [操作耗时](docs/performance-report-2026-10-30.md#fk-delete-columns-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
