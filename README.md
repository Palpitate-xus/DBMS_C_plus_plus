# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>一次查多张表的编号更快了 · 2026-12-25</summary>

可以用 `IN` 一次查多个表名。列表里重复写同一个名字，结果只列一次。不同模式下的同名表仍会各列一行。还修复了混用 `varchar` 和 `name` 时可能漏掉长名称的问题。

[查询示例](docs/MANUAL.md#class-text-20261225) · [性能对照](docs/performance-report-2026-10-30.md#class-text-20261225) · [测试结果](docs/test-report.md#class-text-20261225)

</details>

<details>
<summary>重复查询时可以共用表结构信息 · 2026-12-25</summary>

以前，查一行数据也可能复制整个库的表和列定义。现在只要定义没变，就能重复使用。改列名后提交，其他连接能查到新列名。回滚后，原列名仍然可用。

[性能对照](docs/performance-report-2026-10-30.md#catalog-sharing-20261225) · [测试结果](docs/test-report.md#catalog-sharing-20261225)

</details>

<details>
<summary>可以查到索引用了哪些列、怎么排序 · 2026-12-25</summary>

现在能查到复合索引里每一列的排序方向、空值排在前面还是后面，以及哪些列只用来保存附带数据。重启后仍能读到新建索引的这些设置。

[查询示例](docs/MANUAL.md#index-vectors-20261225) · [升级说明](docs/PACKAGING.md#index-vectors-20261225) · [测试结果](docs/test-report.md#index-vectors-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
