# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以查到长文本存在哪张表里了 · 2026-12-25</summary>

一行数据太大时，数据库可以把长文本分块存放。现在通过系统目录就能查到存放这些数据的表和索引。普通表改名后，仍能通过原来的编号找到它们。

[查询示例](docs/MANUAL.md#toast-catalog-20261225) · [测试结果](docs/test-report.md#toast-catalog-20261225) · [性能对照](docs/performance-report-2026-10-30.md#toast-catalog-20261225)

</details>

<details>
<summary>建表时会检查外键引用的每一列 · 2026-12-25</summary>

以前，一个外键列引用了父表的两列时，数据库可能只检查第一列就允许建表。现在会拒绝这样的定义，并区分表不存在、列不存在和类型不匹配等错误。

[外键示例](docs/MANUAL.md#foreign-key-columns-20261225) · [测试结果](docs/test-report.md#table-types-20261225)

</details>

<details>
<summary>可以按表名查到一整行的数据类型了 · 2026-12-25</summary>

创建普通表时，数据库会同时登记这张表的行类型和对应的数组类型。改表名时它们会一起改名。建表还没提交就意外停机，重启后也能重新使用这个表名。

[使用示例](docs/MANUAL.md#table-types-20261225) · [升级说明](docs/PACKAGING.md#table-types-20261225) · [性能对照](docs/performance-report-2026-10-30.md#table-types-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
