# DBMS C++

一个用 C++ 写的关系型数据库，支持用 SQL 建表、写入和查询数据，可用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [试跑第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>删掉多条订单后，可以一次把它们记下来</summary>

自动记录功能能看到这次删掉的全部订单，包括它们原来的备注。

</details>

<details>
<summary>删订单或改订单编号，不再检查无关的表</summary>

订单明细仍按你设定的规则处理。

</details>

<details>
<summary>删除订单时，能分清没填备注和写了「NULL」</summary>

如果你设置了自动记录，写了 `NULL` 四个字母的订单不会被当作没填备注。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
