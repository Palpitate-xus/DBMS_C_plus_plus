# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>取消导入后可以继续查询，改名和删除会避开备份目录 · 2026-12-26</summary>

修复了取消导入后连接可能一直等待的问题。数据库也能识别失效的备份标记，避免误删备份。按主键查一行的中位耗时在本轮测试中缩短了约 4%～10%。

[使用说明](docs/MANUAL.md#database-locks-20261226) · [测试结果](docs/test-report.md#database-locks-20261226) · [读写耗时](docs/performance-report-2026-10-30.md#database-locks-20261226)

</details>

<details>
<summary>按一组编号查询、更新和删除记录更快了 · 2026-12-26</summary>

按整数主键查几条记录时，数据库可以用索引直接找到这些编号。用 `BETWEEN` 指定范围，按编号倒序取前几行，也可以提前停止读取。这次改动曾让部分短查询变慢，后续修复的结果见[最新复测](docs/performance-report-2026-10-30.md#database-locks-20261226)。

[运行示例](docs/MANUAL.md#integer-ranges-20261226) · [测试结果](docs/test-report.md#integer-ranges-20261226) · [耗时对照](docs/performance-report-2026-10-30.md#integer-ranges-20261226)

</details>

<details>
<summary>带类型转换的主键查询也能用索引了 · 2026-12-26</summary>

按整数主键查一条记录时，写成 `id = $1::integer` 也能直接查索引。应用稍后取数据时，普通单表查询仍能读到绑定参数时的值。回滚到保存点也会关闭此后绑定的查询。

[运行示例](docs/MANUAL.md#bound-query-20261226) · [测试结果](docs/test-report.md#bound-query-20261226) · [耗时对照](docs/performance-report-2026-10-30.md#bound-query-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
