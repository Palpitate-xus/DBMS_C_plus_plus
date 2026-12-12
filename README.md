# DBMS C++

一个用 C++ 编写的关系数据库，可以用 PostgreSQL 的 `psql` 客户端连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>统计文本长度时，只展开用到的文本 · 2026-12-12</summary>

求总字符数或总字节数时，数据库可以边扫描边计算长度，跳过同一行里无关的长文本。[查看测试](docs/test-report.md#stored-text-length-20261212)

</details>

<details>
<summary>整数汇总可以边读边算 · 2026-12-12</summary>

统计数量、总和、平均值或最大最小值时，可以在扫描一张表的同时计算。查询只用整数列时，无需展开同一行的长文本。[查看测试](docs/test-report.md#stored-integer-aggregate-20261212)

</details>

<details>
<summary>读写时能更快检查数据页 · 2026-12-12</summary>

数据库能一次处理更多字节，缩短检查数据页的时间。旧版创建的数据文件可以继续使用。[查看测试](docs/test-report.md#heap-page-fletcher-20261212)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
