# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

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

<details>
<summary>存储函数可以跳出多层循环了 · 2026-12-26</summary>

现在可以给循环起名，直接跳到下一组任务，或一次结束多层循环。循环变量与参数同名时，也能读到原参数。匿名块中有查询结果却没指定接收变量时，会报错并撤销写入。

[运行示例](docs/MANUAL.md#routine-loop-20261226) · [测试结果](docs/test-report.md#routine-loop-20261226) · [耗时对照](docs/performance-report-2026-10-30.md#routine-loop-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
