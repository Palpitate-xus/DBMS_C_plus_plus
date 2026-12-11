# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>查一张表，不必反复翻整份父子表关系 · 2026-12-11</summary>

查总表时，数据库直接找这张表的子表。其他表的父子关系很多，也不用每次查询都把整份清单重新读一遍。

</details>

<details>
<summary>查总表时，不再读到别人的临时表 · 2026-12-11</summary>

如果临时表继承了一张共享表，只有创建临时表的连接能通过共享表看到和改动这些记录。其他连接仍照常读写共享数据。

</details>

<details>
<summary>可以只授予清空指定表的权限 · 2026-12-11</summary>

比如可以让值班人员清空导入表，不用给他们查看数据的权限。如果要连带清空引用这张表的其他表，也得有那些表的清空权限。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
