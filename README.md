# DBMS C++

用 C++ 编写的关系型数据库，可以用 PostgreSQL 的命令行工具 `psql` 建表、写入和查询数据。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一个查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>合计 2,048 行整数，耗时约减半</summary>

用 `SUM` 把一列整数加起来，本机两轮磁盘测试中，合计 2,048 行从 29–37 毫秒缩短到 15–17 毫秒。

</details>

<details>
<summary>把订单总数设为默认值，建表时会报错</summary>

订单数量可以默认填 1。要统计一共有多少笔订单，建表后用 `SELECT COUNT(*) FROM orders`。

</details>

<details>
<summary>给表加列时，跳过已有的列更快了</summary>

用 `ADD COLUMN IF NOT EXISTS` 添加已有的列，会保留它原来的默认值。本机两轮磁盘测试中，跳过这一列从 61–93 毫秒缩短到 7–12 毫秒。

</details>

[查看更新日志](CHANGELOG.md)
