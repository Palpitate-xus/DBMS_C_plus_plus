# DBMS C++

一个用 C++ 写的关系型数据库。用 `psql` 连上后，就可以建表、写入和查询数据。

[编译并运行](docs/MANUAL.md#1-快速开始) · [试一条 SQL 查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>2026-12-10 · 修复一个索引，不用重建整张表的索引</summary>

指定索引名字即可重建它，其他索引不动。单独重建普通索引时，也不用先备份整个数据库。

</details>

<details>
<summary>2026-12-10 · 发现恢复日志损坏，就停止往里写</summary>

数据库会保留原来的记录，并报告写入失败。这些记录是意外关机后恢复数据用的。

</details>

<details>
<summary>2026-12-02 · 一次写入多条记录，少做重复检查</summary>

例如一次导入一批订单，如果表没有全文搜索等需要额外维护的索引，就不用每写一笔都检查一遍。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
