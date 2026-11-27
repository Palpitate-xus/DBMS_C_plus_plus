# DBMS C++

一个用 C++ 写的关系数据库。用 `psql` 连接后，可以用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>按编号合并数据更快</summary>

比如批量更新库存时，数据库可以先找出整数编号相同的商品，再检查其他条件，减少逐条比较的次数。

</details>

<details>
<summary>几笔库存变动可以直接写进一条命令</summary>

把商品编号和新数量直接写进 `MERGE` 命令，就能更新已有商品，也能添加新商品。

</details>

<details>
<summary>一次写入多行数据更快</summary>

比如一次导入多笔订单时，数据库可以共用已经读到的表结构，同时照常检查每笔订单并补上默认值。

</details>

[查看更新日志](CHANGELOG.md)
