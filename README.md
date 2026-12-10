# DBMS C++

一个用 C++ 写的关系型数据库。用 `psql` 连上后，就可以建表、写入和查询数据。

[编译并运行](docs/MANUAL.md#1-快速开始) · [试一条 SQL 查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>2026-12-10 · 类型和函数没改，就不用重新整理</summary>

类型和函数的定义没变时，数据库复用上次整理好的内容。新增、修改或删除这些定义时，仍会保存最新内容。

</details>

<details>
<summary>2026-12-10 · 编号没变，就不用重复保存</summary>

建表时数据库会分配编号。查询或修改现有数据时，如果编号和文件都没变，就不再重写记录编号的文件。

</details>

<details>
<summary>2026-12-10 · 可以只重建指定的索引</summary>

指定索引名字即可重建它，其他索引不动。单独重建普通索引时，也不用先备份整个数据库。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
