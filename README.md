# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、查数据、改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。它还不能直接替代 PostgreSQL。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>可以按固定时长汇总记录 · 2026-12-11</summary>

用 `date_bin()` 可以把记录按 15 分钟、90 秒等时长分组，也可以自己指定从几点开始划分。

</details>

<details>
<summary>查询时可以临时给表的列改名 · 2026-12-11</summary>

用 `FROM orders AS o(order_number)` 可以在这条查询里用 `order_number` 称呼表的第一列，不会改动表本身。

</details>

<details>
<summary>查询视图时，客户端能认出列的来源 · 2026-12-11</summary>

客户端可以认出结果里的字段来自哪个视图。给字段换个显示名，也不会认错来源。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
