# DBMS C++

一个用 C++ 写的数据库，支持用 SQL 建表、查询和修改数据。可以用 `psql` 连接。

[快速上手](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>从一长串数据里取一行更快了</summary>

例如，用 `LIMIT 1` 从一串商品编号、名称和状态里只取第一行。

</details>

<details>
<summary>一次列出很多名称更快了</summary>

例如，用一条 `VALUES` 列出一批商品名称，数据库会直接使用已经读出的文字。

</details>

<details>
<summary>直接写出的数据支持只读写法</summary>

例如，列出几项库存数量时，可以在句尾加 `FOR READ ONLY`。给这些行加锁会报错。

</details>

[查看更新日志](CHANGELOG.md)
