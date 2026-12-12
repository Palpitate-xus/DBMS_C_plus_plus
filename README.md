# DBMS C++

一个用 C++ 编写的关系数据库。可以用 `psql` 连接，用 SQL 建表、写入和查询数据。

[编译并启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>分组后可以用整数算式筛选 · 2026-12-12</summary>

按编号分组后，可以用加法或求余来筛选结果。例如，只保留编号是 3 的倍数的组。

</details>

<details>
<summary>按编号统计时，可以读够前几组就停 · 2026-12-12</summary>

按唯一的整数编号分组并排序时，查询如果只要前 20 组，数据库可以在读够后停下来。

</details>

<details>
<summary>按商品编号分组后，可以按名称筛选 · 2026-12-12</summary>

把商品编号设为主键后，可以按编号统计，再按商品名称筛选结果。查询可以跳过用不到的长说明。

</details>

[更新详情与历史](CHANGELOG.md)
