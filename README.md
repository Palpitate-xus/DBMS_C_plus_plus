# DBMS C++

用 C++ 编写的数据库，可通过 `psql` 连接，用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>按编号修改数据时少读无关记录</summary>

例如，带有 `WITH` 的订单更新也能按编号范围找到要改的行。

</details>

<details>
<summary>可以分别查看总耗时和每步耗时</summary>

例如，查订单时可以只看总耗时和行数。

</details>

<details>
<summary>只看查询行数时可以省去计时</summary>

例如，筛选订单时，可以只看每一步还剩多少行。

</details>

[查看更新日志](CHANGELOG.md)
