# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以用序列编号取号了 · 2026-12-25</summary>

从系统表查到订单号序列的编号后，可以直接用它取号、查看上次取到的号码或设置下一号。序列改名后编号仍然有效。删除后再建同名序列，旧编号不会操作新序列。

[操作示例](docs/MANUAL.md#sequence-oid-20261225) · [测试结果](docs/test-report.md#sequence-oid-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#sequence-oid-20261225)

</details>

<details>
<summary>多个连接取号时，各自使用预留的号码 · 2026-12-25</summary>

订单号每次预留 4 个时，第一个连接取到 1，第二个连接从 5 开始，第一个连接还能接着用 2。现在可以查到预留范围。还修复了部分查询只要一行却取走多个号码的问题。

[取号示例](docs/MANUAL.md#sequence-cache-20261225) · [测试结果](docs/test-report.md#sequence-cache-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#sequence-cache-20261225)

</details>

<details>
<summary>可以查序列从几号开始、每次加多少了 · 2026-12-25</summary>

要检查订单号的起始值、步长和取值范围，可以直接查询 `information_schema.sequences`。查询不会占用号码。知道序列编号时，查它的设置也不用再逐个打开其他序列的文件。

[查询示例](docs/MANUAL.md#sequence-view-20261225) · [测试结果](docs/test-report.md#sequence-view-20261225) · [耗时对照](docs/performance-report-2026-10-30.md#sequence-view-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
