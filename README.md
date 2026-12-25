# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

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

<details>
<summary>修复恢复数据库后两张表可能共用一个编号的问题 · 2026-12-25</summary>

如果备份里的计数文件过旧，恢复后新建的表可能拿到已有表的编号。现在数据库会先检查已经使用的编号，再给新表分配编号。旧表的编号保持不变。

[查看表的编号](docs/MANUAL.md#normal-oid-20261225) · [恢复测试](docs/test-report.md#normal-oid-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
