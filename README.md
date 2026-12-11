# DBMS C++

用 C++ 编写的关系数据库，支持用 SQL 建表、查询和修改数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条 SQL](docs/MANUAL.md#first-query) · [文档](docs/README.md) · [支持的功能和限制](docs/compatibility-contract.md)

## 最近更新

<details>
<summary>跨时区找记录可以用时间索引 · 2026-12-11</summary>

按当地时间查找记录时，数据库可以用现有索引缩小搜索范围。遇到夏令时切换，也会检查所有可能匹配的时间。

</details>

<details>
<summary>当地时间和带时区的时间能正确比较 · 2026-12-11</summary>

把当地时间和带时区的时间放在一起比较时，数据库会按当前连接的时区解释当地时间。比如纽约冬天的凌晨零点与 UTC 的凌晨五点是同一时刻。

</details>

<details>
<summary>按时间段找记录可以用已有索引 · 2026-12-11</summary>

查找某分钟或某个日期内的少量记录时，数据库可以用时间列已有的索引，直接跳到对应的时间范围。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
