# DBMS C++

DBMS C++ 是一个关系型数据库。你可以在终端直接运行它，也可以用 PostgreSQL 客户端 `psql` 连接，用 SQL 建表、查询和修改数据。

[编译与运行](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>统计总记录数和填了 IP 地址的记录数更快了</summary>

一张访问日志表有 1,120 条记录。两轮本机测试中，查总数的时间都缩短了约四成。只统计填了 IP 地址的记录也更快。

</details>

<details>
<summary>一次导出上千条 IP 地址记录更快了</summary>

在本机按编号导出 1,120 条地址记录，两轮测试中，客户端收齐结果的时间都从约 29 毫秒缩短到约 18 毫秒。

</details>

<details>
<summary>导出 IP 地址时，可以指定用数据库自带的转换函数</summary>

现在写 `text(address)` 就能把地址导出为 `192.0.2.7/32` 这样的文字。如果项目里也有自己写的 `text` 函数，写 `pg_catalog.text(address)` 就能明确选用数据库自带的版本。

</details>

[查看更新日志](CHANGELOG.md)
