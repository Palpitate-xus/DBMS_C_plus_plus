# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、查数据、改数据，也可以用 PostgreSQL 的命令行工具 `psql` 连接。它还不能直接替代 PostgreSQL。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>去掉小数末尾多余的零 · 2026-12-11</summary>

用 `trim_scale()` 就能把 `8.4100` 变成 `8.41`。结果还是数字，可以继续算，原数值不变。

</details>

<details>
<summary>日志字段多，翻页少做重复检查 · 2026-12-11</summary>

读取一条日志时，顺便记下哪些字段没填，不用为每一列再去查一次。没填的值仍然和 0、空文字分开。

</details>

<details>
<summary>查日志列表，不必读大段正文 · 2026-12-11</summary>

按时间查最新几条日志时，如果只看编号和时间，数据库可以跳过长正文。点开某条日志时，再查正文就行。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
