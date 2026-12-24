# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>按主键查一行更快了 · 2026-12-24</summary>

查商品编号时，数据库可以让多个检查步骤共用同一次 SQL 解析结果。在 2,048 行的商品表上，两轮测试的查询耗时都减少了约 20%。测试使用未开启编译优化的版本。

[如何复测](docs/performance-report-2026-10-30.md#select-syntax-20261224) · [测试结果](docs/test-report.md#select-syntax-20261224)

</details>

<details>
<summary>异常停机后，数据库可以更快地重新接受连接 · 2026-12-24</summary>

恢复同一张表的多条记录时，数据库可以复用已读过的表结构。在一次批量导入后强制停机，用相同的数据做了四轮对照，重连耗时中位数从 27.62 秒降到 1.83 秒。

[适用范围](docs/MANUAL.md#redo-schema-20261224) · [数据核对](docs/test-report.md#redo-schema-20261224) · [复测方法](docs/performance-report-2026-10-30.md#redo-schema-20261224)

</details>

<details>
<summary>带整数主键的表也能批量导入了 · 2026-12-24</summary>

商品编号是整数主键时，`COPY FROM` 可以把多行一起写入数据页。遇到重复编号，整次导入都会撤销，已有的商品保持原样。

[示例和适用条件](docs/MANUAL.md#copy-keys-20261224) · [回滚和恢复测试](docs/test-report.md#copy-keys-20261224) · [导入耗时](docs/performance-report-2026-10-30.md#copy-keys-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
