# DBMS C++

用 C++ 编写的关系数据库，支持使用 `psql` 连接并执行 SQL。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>批量更新库存时查补货量更快 · 2026-12-12</summary>

补货单较大时，按商品编号更新库存会少做许多重复计算。[查看实测](docs/performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212)

</details>

<details>
<summary>更新库存时可以从补货单查数量 · 2026-12-12</summary>

按商品编号查到补货数量后，可以在同一条命令里加到现有库存上。[查看示例](docs/MANUAL.md#merge-with-lookup)

</details>

<details>
<summary>批量入库时可以只处理已确认的商品 · 2026-12-12</summary>

一条命令就能选出已确认的商品，再更新已有商品的库存或登记新商品。[查看示例](docs/MANUAL.md#merge-with-source)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
