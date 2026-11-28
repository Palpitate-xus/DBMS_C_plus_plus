# DBMS C++

用 C++ 编写的数据库，可通过 `psql` 连接，用 SQL 建表、查询和修改数据。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>只看查询行数时可以省去计时</summary>

例如，筛选订单时，可以只看每一步还剩多少行。

</details>

<details>
<summary>可以查看一份清单实际读了几行</summary>

例如，跳过清单的第一行再取一行，报告会显示读了两行、返回一行。

</details>

<details>
<summary>从长清单里取第一行更快了</summary>

在一次 2,048 行的测试中，只取第一行的典型耗时从约 0.30 秒降到 0.19 秒。

</details>

[查看更新日志](CHANGELOG.md)
