# DBMS C++

用 C++ 编写的数据库，可通过 `psql` 连接，用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>从长清单里取第一行更快了</summary>

在一次 2,048 行的测试中，只取第一行的典型耗时从约 0.30 秒降到 0.19 秒。

</details>

<details>
<summary>直接列出一大批名称更快了</summary>

例如，把许多商品名直接写在一条 `VALUES` 语句里，返回整份清单所需的时间更短了。

</details>

<details>
<summary>可以把直接列出的数据标为只读</summary>

例如，用 `VALUES` 列出几项库存数量时，可以在句尾加 `FOR READ ONLY`，说明这条语句只用于读取。

</details>

[查看更新日志](CHANGELOG.md)
