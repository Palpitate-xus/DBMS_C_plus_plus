# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、读写数据，也可以用 `psql` 连接。目前只支持一部分 PostgreSQL 功能。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用手册](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>只差一微秒，也能按时间排对 · 2026-12-11</summary>

订单、日志的时间即使只差一微秒，也会按先后顺序排列。带时区的时间戳按实际发生的时刻比较。

</details>

<details>
<summary>跨夏令时，也能按当地的一天统计 · 2026-12-11</summary>

换钟那天，当地的一天可能只有 23 小时。现在可以选择按当地的一天统计，或者固定往前数 24 小时。

</details>

<details>
<summary>一条查询就能算最近七天的销量 · 2026-12-11</summary>

可以按日期或时间划范围。比如每看一笔订单，就计算它当天和前六天的销量，不用先补出没卖货的日期。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
