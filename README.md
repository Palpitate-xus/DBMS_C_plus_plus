# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>按一组编号查询、更新和删除记录更快了 · 2026-12-26</summary>

按整数主键查几条记录时，数据库可以用索引直接找到这些编号。用 `BETWEEN` 指定范围，按编号倒序取前几行，也可以提前停止读取。部分原本就能用索引的短查询变慢了，详情见耗时对照。

[运行示例](docs/MANUAL.md#integer-ranges-20261226) · [测试结果](docs/test-report.md#integer-ranges-20261226) · [耗时对照](docs/performance-report-2026-10-30.md#integer-ranges-20261226)

</details>

<details>
<summary>带类型转换的主键查询也能用索引了 · 2026-12-26</summary>

按整数主键查一条记录时，写成 `id = $1::integer` 也能直接查索引。应用稍后取数据时，普通单表查询仍能读到绑定参数时的值。回滚到保存点也会关闭此后绑定的查询。

[运行示例](docs/MANUAL.md#bound-query-20261226) · [测试结果](docs/test-report.md#bound-query-20261226) · [耗时对照](docs/performance-report-2026-10-30.md#bound-query-20261226)

</details>

<details>
<summary>临时视图可以和普通视图同名了 · 2026-12-26</summary>

不同连接可以各自创建同名的临时视图，不会覆盖原来的视图。还修复了分页查询在最后一页刚好取满时提前结束的问题。存储函数现在也可以用 `CASE` 选择要执行的语句。

[运行示例](docs/MANUAL.md#query-fixes-20261226) · [测试结果](docs/test-report.md#query-fixes-20261226) · [耗时对照](docs/performance-report-2026-10-30.md#query-fixes-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
