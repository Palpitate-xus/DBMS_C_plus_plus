# DBMS C++

一个用 C++ 写的关系型数据库。用 `psql` 连接后，就可以建表、写入和查询数据。

[编译并启动数据库](docs/MANUAL.md#1-快速开始) · [试着查一笔订单](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>订单可以按发货流程排序了</summary>

把订单状态依次定义为“待发货、已发货、已签收”，查询就能按这个顺序列出订单。以前有些表一加排序就会报错。

</details>

<details>
<summary>修好了部分客户端写不进订单状态的问题</summary>

有些客户端以前保存“已发货”会提示“不支持参数类型”。现在用这些客户端也能保存，拼错状态时仍会收到错误提示。

</details>

<details>
<summary>订单没填发货状态时，可以显示计划状态</summary>

例如，一笔订单只填了计划状态“待发货”，另一笔填了实际状态“已发货”。现在一条查询就能分别显示这两个状态。

</details>

[查看更新日志](CHANGELOG.md)
