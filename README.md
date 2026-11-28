# DBMS C++

一个用 C++ 编写的关系型数据库。你可以用 PostgreSQL 的命令行工具 `psql` 连接，建表并查询数据。

[编译和启动](docs/MANUAL.md#1-快速开始) · [运行第一个查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>查最小和最大的订单号更快了</summary>

在 4,096 笔订单的测试中，旧版要逐笔查看订单号，新版只读两笔就能找出最小号和最大号。

</details>

<details>
<summary>修正了按价格从高到低求平均时的错误</summary>

三笔订单的价格是 2 元、2 元和 10 元。每种价格只算一次，从高到低求平均，现在得到 6 元。旧版会算成 0。

</details>

<details>
<summary>统计订单里有多少种商品更快了</summary>

数完 1,000 条订单明细里的 500 种商品，两次本机磁盘测试都从半秒以上缩短到 0.15 秒以内。

</details>

[更新详情和测试结果](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
