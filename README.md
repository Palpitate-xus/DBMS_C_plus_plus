# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、读写数据，也可以用 `psql` 连接。目前只支持一部分 PostgreSQL 功能。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>拼好的文字也能排对顺序 · 2026-12-11</summary>

比如把姓和名拼在一起再排序。不论写这列的名字，还是写它是第几列，都会按同一套规则排。

</details>

<details>
<summary>每组只取第一条 · 2026-12-11</summary>

比如按客户分组、按下单时间从新到旧排，就能查到每位客户的最新订单。

</details>

<details>
<summary>金额写成 1.0 或 1.00，都算同一个数 · 2026-12-11</summary>

两份清单的其他内容都一样、只有金额写法不同时，合并结果只留一份。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
