# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、读写数据，也可以用 `psql` 连接。目前只支持一部分 PostgreSQL 功能。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>一条查询就能算最近七天的销量 · 2026-12-11</summary>

可以按日期或时间划范围。比如每看一笔订单，就计算它当天和前六天的销量，不用先补出没卖货的日期。

</details>

<details>
<summary>数附近有几笔订单，不必逐笔再数 · 2026-12-11</summary>

算每笔订单前后的记录数时，可以直接得出数量。取附近的第几笔时，也不用从第一笔开始找。

</details>

<details>
<summary>拼好的文字也能排对顺序 · 2026-12-11</summary>

比如把姓和名拼在一起再排序。不论写这列的名字，还是写它是第几列，都会按同一套规则排。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
