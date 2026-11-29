# DBMS C++

一个用 C++ 编写的关系型数据库。用 PostgreSQL 客户端 `psql` 连接后，就可以用 SQL 建表、读写数据。

[编译和启动](docs/MANUAL.md#1-快速开始) · [运行第一个查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>更快查出一批订单中最早和最晚的状态</summary>

订单状态按“排队、处理中、完成”这样的先后顺序比较。在 512 笔订单、48 种状态的本机测试中，一次查出最早和最晚的状态，从约 80 毫秒缩短到约 12 毫秒。

</details>

<details>
<summary>查最小和最大的订单号，只需读两笔订单</summary>

在 4,096 笔订单的测试中，旧版要读完全部订单。新版沿着按订单号排列的索引，各读一端就能找到两个号码。

</details>

<details>
<summary>修正了平均价被算成 0 元的问题</summary>

三笔订单分别是 2 元、2 元和 10 元。按价格从高到低排列，每种价格只算一次，平均价应是 6 元。旧版在这种查询里会返回 0 元。

</details>

[完整更新日志](CHANGELOG.md)
