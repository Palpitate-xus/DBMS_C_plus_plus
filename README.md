# DBMS C++

一个用 C++ 写的关系型数据库。用 `psql` 连上后，就可以建表、写入和查询数据。

[编译并运行](docs/MANUAL.md#1-快速开始) · [试一条 SQL 查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>2026-12-10 · 普通读写少重写一份文件</summary>

建表时数据库会分配编号。查询或修改现有数据时，如果编号和文件都没变，就不再重写记录编号的文件。

</details>

<details>
<summary>2026-12-10 · 修复一个索引，不用重建整张表的索引</summary>

指定索引名字即可重建它，其他索引不动。单独重建普通索引时，也不用先备份整个数据库。

</details>

<details>
<summary>2026-12-10 · 发现恢复日志损坏，就停止往里写</summary>

数据库会保留原来的记录，并报告写入失败。这些记录是意外关机后恢复数据用的。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
