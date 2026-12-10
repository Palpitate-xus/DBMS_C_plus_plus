# DBMS C++

一个用 C++ 写的数据库，可以用 SQL 建表、写入和查询数据。你可以直接在终端里使用，也可以用 PostgreSQL 的命令行工具 `psql` 连接。

## 快速开始

1. [编译数据库](docs/MANUAL.md#编译)
2. [启动并登录](docs/MANUAL.md#运行)
3. [试着写入并查询两笔订单](docs/MANUAL.md#first-query)

[使用文档](docs/README.md) · [与 PostgreSQL 有哪些不同](docs/postgresql-comparison.md)

## 最近更新

<details>
<summary>写查询时，可以把一组值拆开再使用 · 2026-12-10</summary>

手写几行查询数据时，可以把已有的商品编号和备注直接放进去。也可以把它们与发货状态组合成一组值，不必逐项重写。

</details>

<details>
<summary>把函数返回的一组值显示成多列 · 2026-12-10</summary>

如果函数返回商品编号和备注，在查询里加上 `.*`，这两项就会各占一列。

</details>

<details>
<summary>直接读取函数返回的一个字段 · 2026-12-10</summary>

如果函数同时返回商品编号和备注，现在可以在查询里只取商品编号，不必把两项都取回来。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
