# DBMS C++

用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条 SQL](docs/MANUAL.md#first-query) · [阅读文档](docs/README.md)

## 最近更新

<details>
<summary>重复导入未发货订单时可以更新旧记录 · 2026-12-11</summary>

导入时可以设置成按编号更新已有的未发货订单。同一编号的已发货订单会保留原样。

</details>

<details>
<summary>同一编号只允许一笔未发货订单 · 2026-12-11</summary>

可以设置成只检查未发货订单的编号。订单改回未发货时，如果已有一笔同编号的未发货订单，数据库会拒绝这次修改。

</details>

<details>
<summary>可以按编号快速查找未发货订单 · 2026-12-11</summary>

如果经常按编号找未发货的订单，可以给这部分订单建索引。查询写明只找未发货的订单时，数据库可以只在这些记录里查找。

</details>

[更新详情和历史记录](CHANGELOG.md)
