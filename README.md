# DBMS C++

用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条 SQL](docs/MANUAL.md#first-query) · [阅读文档](docs/README.md)

## 最近更新

<details>
<summary>用具体时间查订单日期，也能用索引 · 2026-12-11</summary>

UTC 的 6 月 30 日 16:00 是北京时间的 7 月 1 日零点。按北京时间用这个时刻查订单日期，数据库可以用索引找到 7 月 1 日的订单。

</details>

<details>
<summary>按当地时间查日志，可以用已有索引 · 2026-12-11</summary>

日志按 UTC 保存时，可以直接用纽约时间查某一刻的记录。数据库会换算时间，再用日志的时间索引查找。

</details>

<details>
<summary>当地时间可以和 UTC 时间直接比较 · 2026-12-11</summary>

把数据库连接的时区设为纽约后，查询会把冬天的当地零点和 UTC 的早上 5 点当成同一时刻。

</details>

[更新详情和历史记录](CHANGELOG.md)
