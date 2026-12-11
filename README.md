# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、读写数据，也可以用 `psql` 连接。目前只支持一部分 PostgreSQL 功能。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>只看一台设备的日志，也能用时间索引翻页 · 2026-12-11</summary>

查最新几条日志时，数据库会跳过其他设备的记录，继续找够这一页。不匹配的日志不会占掉名额。

</details>

<details>
<summary>从上一页的最后一条接着查 · 2026-12-11</summary>

记住上一页最后一条的时间和编号，就能继续往后查。即使后面还有时间相同的日志，也不会整组跳过。

</details>

<details>
<summary>同一时间的日志，也能按编号翻页 · 2026-12-11</summary>

多条日志时间相同时，先按时间、再按编号取一页。数据库可以用时间索引先缩小范围，不必把全部日志重新排一遍。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
