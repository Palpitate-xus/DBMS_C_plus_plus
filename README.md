# DBMS C++

这是一个用 C++ 编写的关系数据库。启动后可用 `psql` 连接，再用 SQL 建表、查询和修改数据。

[编译和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>导入新订单时更快确认编号是否已用过 · 2026-12-11</summary>

如果只要求未发货订单的编号不能重复，给这些订单新建或重建索引后，数据库就能更快确认新编号是否可用。

</details>

<details>
<summary>再次导入同一笔未发货订单时可以更新原订单 · 2026-12-11</summary>

导入时可以按编号更新已有的未发货订单。同一编号的已发货订单会保留原样。

</details>

<details>
<summary>同一编号只允许一笔未发货订单 · 2026-12-11</summary>

可以要求未发货订单的编号不能重复。订单改回未发货时，如果已有同编号的未发货订单，数据库就会拒绝这次修改。

</details>

[更新详情和历史记录](CHANGELOG.md)
