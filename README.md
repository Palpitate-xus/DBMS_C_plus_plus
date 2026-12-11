# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、读写数据，也可以用 `psql` 连接。目前只支持一部分 PostgreSQL 功能。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>同一时间的日志，也能按编号翻页 · 2026-12-11</summary>

多条日志时间相同时，先按时间、再按编号取一页。数据库可以用时间索引先缩小范围，不必把全部日志重新排一遍。

</details>

<details>
<summary>查最新几条日志，可以直接用时间索引 · 2026-12-11</summary>

按时间查最近几条记录时，如果已有合适的索引，就不用把整张表读一遍。

</details>

<details>
<summary>只差一微秒，也能按时间排对 · 2026-12-11</summary>

订单、日志的时间即使只差一微秒，也会按先后顺序排列。带时区的时间戳按实际发生的时刻比较。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
