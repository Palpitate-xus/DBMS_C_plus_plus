# DBMS C++

一个用 C++ 写的关系型数据库。用 `psql` 连上后，就可以建表、写入和查询数据。

[编译并运行](docs/MANUAL.md#1-快速开始) · [试一条 SQL 查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>2026-12-10 · 可以把一组字段转成自定义类型</summary>

用 `ROW(...)` 组合几个值，再转成自己定义的类型。这个值可以传给 SQL 函数，函数也可以把它原样返回。

</details>

<details>
<summary>2026-12-10 · 自定义的多字段类型可以写进函数定义</summary>

先用 `CREATE TYPE` 定义一组字段，再在函数里声明这个参数或返回类型。数据库重新启动后仍能找到定义。

</details>

<details>
<summary>2026-12-10 · 类型和函数没改，就不用重新整理</summary>

类型和函数的定义没变时，数据库复用上次整理好的内容。新增、修改或删除这些定义时，仍会保存最新内容。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
