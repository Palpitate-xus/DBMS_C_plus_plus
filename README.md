# DBMS C++

DBMS C++ 是一个可以在本地运行的关系型数据库。你可以在终端用 SQL 建表、查询和修改数据，也可以用 PostgreSQL 客户端 `psql` 连接。

[编译与运行](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>修好了意外重启后提示提交成功、数据却没变的问题</summary>

例如，应用先让数据库准备删除 50 条记录、新增 1 条。如果服务器这时意外重启，重新连接并确认提交后，这 50 条记录会被删除，新记录也能查到。

</details>

<details>
<summary>把日志条数写进汇总表更快了</summary>

统计 1,120 条访问记录，再把总数写进另一张表，两轮本机测试都少用了约三分之一的时间。

</details>

<details>
<summary>统计总记录数和填了 IP 地址的记录数更快了</summary>

一张访问日志表有 1,120 条记录。两轮本机测试中，查总数的时间都缩短了约四成。只统计填了 IP 地址的记录也更快。

</details>

[更新详情和测试结果](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
