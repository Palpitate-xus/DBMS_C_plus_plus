# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、读写数据，也可以用 `psql` 连接。目前只支持一部分 PostgreSQL 功能。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>每组只取第一条 · 2026-12-11</summary>

比如按客户分组、按下单时间从新到旧排，就能查到每位客户的最新订单。

</details>

<details>
<summary>金额写成 1.0 或 1.00，都算同一个数 · 2026-12-11</summary>

两份清单的其他内容都一样、只有金额写法不同时，合并结果只留一份。

</details>

<details>
<summary>清单里的数字按大小排序 · 2026-12-11</summary>

把重量和编号放进一份清单后，可以按重量排。重量是 2 的会排在重量是 10 的前面。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
