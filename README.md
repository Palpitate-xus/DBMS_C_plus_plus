# DBMS C++

一个用 C++ 写的数据库，可以用 SQL 建表、写入和查询数据。你可以直接在终端里使用，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

## 快速开始

1. [编译数据库](docs/MANUAL.md#编译)
2. [启动并登录](docs/MANUAL.md#运行)
3. [试着写入并查询两笔订单](docs/MANUAL.md#first-query)

[使用文档](docs/README.md) · [与 PostgreSQL 有哪些不同](docs/postgresql-comparison.md)

## 最近更新

<details>
<summary>直接读取函数返回的一个字段 · 2026-12-10</summary>

如果函数同时返回商品编号和备注，现在可以在查询里只取商品编号，不必把两项都取回来。

</details>

<details>
<summary>把几个值一起传给 SQL 函数 · 2026-12-10</summary>

例如，把商品编号 `7` 和备注「已发货」放在一起。函数可以一次收到这两项，也可以把它们一起返回。

</details>

<details>
<summary>给一组字段起名，供函数重复使用 · 2026-12-10</summary>

例如，给「商品编号和备注」起名叫「商品信息」。不同函数都可以声明要接收或返回商品信息，重启后这些定义仍然有效。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
