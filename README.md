# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>清单不能重复时，1.0 和 1.00 算同一个重量 · 2026-12-11</summary>

两张包裹清单如果只差重量的写法，数据库会拒绝存入重复清单。重建用于防止重复的索引时，也会检查旧数据。

</details>

<details>
<summary>内存较小时，给清单排序比以前快 · 2026-12-11</summary>

数据库借用磁盘给清单排序时，不再为每个包裹重复写下重量、备注这些字段的说明。结果顺序不变。

</details>

<details>
<summary>给包裹清单排序时，2 公斤排在 10 公斤前面 · 2026-12-11</summary>

查询按数字比较重量，不按写法比较。所以两张清单如果只差 `1.0` 和 `1.00` 这两种写法，也会被视为相同。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
