# DBMS C++

用 C++ 编写的关系型数据库。可以用 SQL 建表、写入和查询数据，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [建表并查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>删除记录时，触发器能分清空值和文字</summary>

例如，从订单总表删除记录时，可以只为没填备注的订单留下记录。备注里写了 `NULL` 的订单不会被当成没填备注。

</details>

<details>
<summary>批量删除旧记录时，少写日志</summary>

例如，清理一批旧订单时，如果这些订单存放在一起，数据库可以把多次删除合记一笔。没提交的删除可以撤销，已提交的删除在重启后仍然有效。

</details>

<details>
<summary>从总表也能修改或删除子表里的记录</summary>

例如，从订单总表发出修改或删除命令，也会处理地区子表中符合条件的订单。只想改总表时，加上 `ONLY`。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
