# DBMS C++

一个用 C++ 写的关系型数据库，支持用 SQL 建表、写入和查询数据，可用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [试跑第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>删一批记录时，少重复读同一处数据</summary>

存放在一起的记录可以一次取出，删除结果不变。

</details>

<details>
<summary>添加或改动一批订单后，可以一起记下来</summary>

可以保留修改前后的数量。删除后自动归档时，归档表也能一次处理整批记录。

</details>

<details>
<summary>删掉多条订单后，可以一次把它们记下来</summary>

自动记录功能能看到这次删掉的全部订单，包括它们原来的备注。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
