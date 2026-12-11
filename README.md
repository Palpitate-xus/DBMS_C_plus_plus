# DBMS C++

用 C++ 编写的关系数据库，支持用 SQL 建表、查询和修改数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条 SQL](docs/MANUAL.md#first-query) · [文档](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>固定的时间换算只算一次 · 2026-12-11</summary>

当时间和截断单位都写在 SQL 里，且结果与当前连接的时区无关时，数据库会在读表前算一次。生成列可以按指定时区计算每天的起点。

</details>

<details>
<summary>日志可以按当地日期统计 · 2026-12-11</summary>

用 `date_trunc()` 可以按分钟、小时或日期统计日志。带时区的日志可以按指定地点的当地时间统计，例如按纽约的零点划分每天的记录。

</details>

<details>
<summary>可以按固定时长汇总记录 · 2026-12-11</summary>

用 `date_bin()` 可以把记录按 15 分钟、90 秒等时长分组，也可以自己指定从几点开始划分。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
