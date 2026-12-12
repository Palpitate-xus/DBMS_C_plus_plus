# DBMS C++

一个用 C++ 编写的 SQL 数据库，可以用 PostgreSQL 的 `psql` 客户端连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [查询示例](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>从列很多的表里取几列更快了 · 2026-12-12</summary>

例如，从一张有几十列的商品表里查询名称、品牌和产地时，数据库会提前记住所需列的位置。

</details>

<details>
<summary>修复了按商品统计销售额时可能算成零的问题 · 2026-12-12</summary>

查询可以先算出每笔订单的「数量 × 单价」，再分别汇总每种商品的销售额。

</details>

<details>
<summary>把整张订单表的金额加起来更快了 · 2026-12-12</summary>

当数量和单价都用整数存储时，数据库可以边读订单边算金额，一次就能算出总额。

</details>

[查看完整更新日志](CHANGELOG.md)
