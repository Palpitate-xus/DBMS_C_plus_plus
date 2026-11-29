# DBMS C++

一个用 C++ 编写的关系型数据库。用 PostgreSQL 的命令行工具 `psql` 连接后，就能建表、保存和查询数据。

[编译与运行](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>用大于号倒序查订单，现在能排对了</summary>

用大于号指定倒序时，以前有些查询仍把最小的订单号排在前面。现在从最大的编号往回查，在 1,536 笔订单的测试中，取前 12 笔就只读了 12 笔。

</details>

<details>
<summary>订单可以按发货流程排序了</summary>

把订单状态依次定义为“待发货、已发货、已签收”，查询就能按这个顺序列出订单。以前有些表一加排序就会报错。

</details>

<details>
<summary>修好了部分客户端写不进订单状态的问题</summary>

有些客户端以前保存“已发货”会提示“不支持参数类型”。现在用这些客户端也能保存，拼错状态时仍会收到错误提示。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
