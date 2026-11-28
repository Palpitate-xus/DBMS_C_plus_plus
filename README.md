# DBMS C++

一个用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>同时修改同一件商品时，会核对最新库存</summary>

如果一次库存同步要等另一笔修改提交，就会按提交后的库存决定是更新、删除还是跳过这条记录。

</details>

<details>
<summary>可以从另一张表取值，一次更新多列</summary>

例如从补货单查到商品的数量和备注，就能一起写进库存表。

</details>

<details>
<summary>交换两列的值只需写一次更新</summary>

例如把可用库存和预留库存的数量互换，两列都会使用对方原来的数量。

</details>

[查看更新日志](CHANGELOG.md)
