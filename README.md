# DBMS C++

一个用 C++ 编写的关系数据库。可以用 `psql` 连接，用 SQL 建表、写入和查询数据。

[编译并启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>抽查订单时，可以跳过无关备注 · 2026-12-12</summary>

抽取一批订单后，如果只按订单编号筛选和计数，数据库可以跳过备注。

</details>

<details>
<summary>可以只抽查一部分数据 · 2026-12-12</summary>

可以先抽取约 5% 的订单做初步分析。表没变时，用同一个数字可以再抽到同一批订单。

</details>

<details>
<summary>从列很多的表里查几列更快了 · 2026-12-12</summary>

在测试中，从一张有 48 个文本列的表里查询 4 列，等待时间缩短了。

</details>

[更新详情与历史](CHANGELOG.md)
