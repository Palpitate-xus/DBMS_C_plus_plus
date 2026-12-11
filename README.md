# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、查数据、改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。它还不能直接替代 PostgreSQL。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>三角函数可以直接用角度 · 2026-12-11</summary>

不用先把角度换成弧度。用 `sind(30)` 得到 0.5，用 `cosd(90)` 得到 0。

</details>

<details>
<summary>固定数字的对数，不必每行重算 · 2026-12-11</summary>

如果查询每一行都用同一个固定数字算对数，数据库只算一次。输入不对时，会在返回结果表头前报错。用每行自己的数字时，仍按行计算。

</details>

<details>
<summary>去掉小数末尾多余的零 · 2026-12-11</summary>

用 `trim_scale()` 就能把 `8.4100` 变成 `8.41`。结果还是数字，可以继续算，原数值不变。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
