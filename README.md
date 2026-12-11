# DBMS C++

用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条 SQL](docs/MANUAL.md#first-query) · [阅读文档](docs/README.md)

## 最近更新

<details>
<summary>未发货的订单可以单独建索引 · 2026-12-11</summary>

如果经常按编号找未发货的订单，可以给这部分订单建索引。查询写明只找未发货的订单时，数据库可以只在这些记录里查找。

</details>

<details>
<summary>查某地一整天的日志，可以建索引 · 2026-12-11</summary>

可以给日志建立按纽约日期查找的索引。查询某一天时，数据库会按纽约的零点划分日期，夏令时切换的那天也一样。

</details>

<details>
<summary>用具体时间查订单日期，也能用索引 · 2026-12-11</summary>

UTC 的 6 月 30 日 16:00 是北京时间的 7 月 1 日零点。按北京时间用这个时刻查订单日期，数据库可以用索引找到 7 月 1 日的订单。

</details>

[更新详情和历史记录](CHANGELOG.md)
