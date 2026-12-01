# DBMS C++

一个用 C++ 写的关系型数据库。可以用 `psql` 连接，用 SQL 建表、写入和查询数据。

[编译并启动](docs/MANUAL.md#1-快速开始) · [建表并查询](docs/MANUAL.md#first-query) · [查看文档](docs/README.md)

## 最近更新

<details>
<summary>批量删除时减少重复读取</summary>

删除多条存放在一起的记录时，数据库可以一起读取它们。删除结果不变。

</details>

<details>
<summary>批量新增或修改后，可一次记录整批变化</summary>

比如一次修改多笔订单，可以把修改前后的数量一起写到记录表。

</details>

<details>
<summary>批量删除后，可一次保存被删记录</summary>

比如删除一批旧订单时，可以自动把它们连同原来的备注一起存到归档表。

</details>

[查看完整更新日志](CHANGELOG.md)
