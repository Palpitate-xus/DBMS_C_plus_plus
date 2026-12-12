# DBMS C++

用 C++ 编写的关系数据库。支持用 SQL 建表、写入和查询数据，可以用 PostgreSQL 的 `psql` 客户端连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>统计文本长度时，少处理无关内容 · 2026-12-12</summary>

例如，统计一张表中所有标题共有多少个字符时，数据库可以跳过同一行里的长篇正文。

</details>

<details>
<summary>统计整数时，可以边读边算 · 2026-12-12</summary>

例如，查询一张销售表中的记录数、总销量和最大销量时，可以在读表的同时算出结果。

</details>

<details>
<summary>读写数据时，完整性检查更快 · 2026-12-12</summary>

数据库可以更快检查每块数据的完整性。旧版创建的数据文件可以直接使用。

</details>

[更新详情与历史记录](CHANGELOG.md)
