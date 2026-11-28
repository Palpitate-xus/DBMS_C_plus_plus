# DBMS C++

一个用 C++ 编写的 SQL 数据库。用 `psql` 连接后，就可以建表、写入和查询数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>参考另一张表修改订单时少读无关记录</summary>

例如，从修正清单读取新数量时，数据库可以先按店铺和订单号找到要改的订单。

</details>

<details>
<summary>按订单编号和状态修改数据时少读记录</summary>

例如，给出店铺和订单号后，数据库可以直接找到订单，再检查它是否仍待发货。

</details>

<details>
<summary>按编号批量修改或删除时少读无关记录</summary>

例如，先算出要增加的数量，再修改 21 到 28 号订单时，数据库可以直接找到这个范围内的记录。

</details>

[查看更新日志](CHANGELOG.md)
