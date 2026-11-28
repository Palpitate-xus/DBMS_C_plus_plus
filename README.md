# DBMS C++

一个用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>按编号合并少量记录时，可以用普通索引查找</summary>

例如给仓库表里几件商品补库存，有编号索引时，可以直接找出这几件商品的记录。

</details>

<details>
<summary>内容相同的两条记录可以分别更新</summary>

批量更新时，即使两条记录的商品、数量和备注都相同，也能给它们各自分配编号。

</details>

<details>
<summary>同时修改同一件商品时，会核对最新库存</summary>

如果一次库存同步要等另一笔修改提交，就会按提交后的库存决定是更新、删除还是跳过这条记录。

</details>

[查看更新日志](CHANGELOG.md)
