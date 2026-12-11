# DBMS C++

用 C++ 编写的关系数据库，支持用 SQL 建表、查询和修改数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条 SQL](docs/MANUAL.md#first-query) · [文档](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>按时间段找记录可以用已有索引 · 2026-12-11</summary>

查找某分钟或某个日期内的少量记录时，数据库可以用时间列已有的索引，直接跳到对应的时间范围。

</details>

<details>
<summary>固定的时间换算只算一次 · 2026-12-11</summary>

当时间和截断单位都写在 SQL 里，且结果与当前连接的时区无关时，数据库会在读表前算一次。生成列可以按指定时区计算每天的起点。

</details>

<details>
<summary>日志可以按当地日期统计 · 2026-12-11</summary>

用 `date_trunc()` 可以按分钟、小时或日期统计日志。带时区的日志可以按指定地点的当地时间统计，例如按纽约的零点划分每天的记录。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
