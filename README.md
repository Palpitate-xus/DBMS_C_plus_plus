# DBMS C++

用 C++ 编写的关系型数据库，可以用 PostgreSQL 的命令行工具 `psql` 建表、写入和查询数据。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一个查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>从 2,048 行里挑 17 行求和，只需读取这 17 行</summary>

测试表有 2,048 笔订单，订单编号是整数主键。合计前 17 笔的数量，两轮磁盘测试从约 21–22 毫秒缩短到约 5 毫秒。

</details>

<details>
<summary>合计 2,048 行整数，耗时约减半</summary>

用 `SUM` 把一列整数加起来，本机两轮磁盘测试中，合计 2,048 行从 29–37 毫秒缩短到 15–17 毫秒。

</details>

<details>
<summary>把订单总数设为默认值，建表时会报错</summary>

订单数量可以默认填 1。要统计一共有多少笔订单，建表后用 `SELECT COUNT(*) FROM orders`。

</details>

[查看更新日志](CHANGELOG.md)
