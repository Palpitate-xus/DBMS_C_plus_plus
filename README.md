# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、查数据、改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。它还不能直接替代 PostgreSQL。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>固定数字的对数，不必每行重算 · 2026-12-11</summary>

如果查询每一行都用同一个固定数字算对数，数据库只算一次。输入不对时，会在返回结果表头前报错。用每行自己的数字时，仍按行计算。

</details>

<details>
<summary>去掉小数末尾多余的零 · 2026-12-11</summary>

用 `trim_scale()` 就能把 `8.4100` 变成 `8.41`。结果还是数字，可以继续算，原数值不变。

</details>

<details>
<summary>日志字段多，翻页少做重复检查 · 2026-12-11</summary>

读取一条日志时，顺便记下哪些字段没填，不用为每一列再去查一次。没填的值仍然和 0、空文字分开。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
