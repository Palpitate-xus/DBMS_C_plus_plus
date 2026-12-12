# DBMS C++

一个用 C++ 编写的 SQL 数据库，可以用 PostgreSQL 的 `psql` 客户端连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [查询示例](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>抽样后筛选时，可以跳过用不到的长文本 · 2026-12-12</summary>

例如，抽取一批订单后按编号筛选并计数，数据库只需要处理编号，可以跳过订单备注。

</details>

<details>
<summary>可以从一张表里抽取部分数据 · 2026-12-12</summary>

例如，只抽取约 5% 的订单做初步分析。表未改动时，可以用同一个数字重复取样。

</details>

<details>
<summary>从列很多的表里取几列更快了 · 2026-12-12</summary>

例如，从一张有几十列的商品表里查询名称、品牌和产地时，数据库会提前记住所需列的位置。

</details>

[查看完整更新日志](CHANGELOG.md)
