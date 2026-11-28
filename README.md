# DBMS C++

一个用 C++ 编写的 SQL 数据库。你可以用 PostgreSQL 的命令行工具 `psql` 建表、查询数据和执行事务。

[编译并运行](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>查金额时，可以先看结果会保留几位小数</summary>

例如，查询把订单金额设为最多五位数字，其中两位是小数。现在用 `psql` 查看结果列，会看到 `numeric(5,2)`，即使没有订单符合条件也是如此。

</details>

<details>
<summary>一次计算多个整数的绝对值更快了</summary>

在一条查询里计算 24 个整数常量的绝对值。本机磁盘上测了两轮，耗时从约 24 毫秒降到约 23 毫秒。

</details>

<details>
<summary>更新数据前，可以先查看结果有哪些列</summary>

例如，一条更新语句会返回订单号和新数量。现在，客户端在执行前就能读到这两列的名称和类型，即使没有订单符合条件也一样。

</details>

[查看更新日志](CHANGELOG.md)
