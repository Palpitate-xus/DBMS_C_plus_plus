# DBMS C++

一个用 C++ 编写的关系型数据库。可以用 PostgreSQL 的命令行工具 `psql` 连接，用 SQL 建表、查询和修改数据。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一个查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>把订单总数写成一列的默认值，建表时就会报错</summary>

订单数量可以默认填 1。如果要知道有多少笔订单，可以建表后用 `SELECT COUNT(*) FROM orders` 查询。把 `COUNT(*)` 写成某一列的默认值，现在会在建表时收到提示。

</details>

<details>
<summary>重复运行加列命令，跳过已有列更快了</summary>

给订单表添加“数量”时，如果这列已经有了，命令会跳过它，保留原来的默认值。本机两轮磁盘测试中，这一步从约 61–93 毫秒降到了 7–12 毫秒。

</details>

<details>
<summary>默认值用到了同一行的其他列，建表时就会报错</summary>

订单金额要用数量乘以单价。把这个算式写成默认值，建表时会报错。写成计算列后，插入 3 件、单价 7 元的订单，金额就会自动填入 21 元。

</details>

[查看更新日志](CHANGELOG.md)
