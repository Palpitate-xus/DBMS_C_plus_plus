# DBMS C++

用 C++ 编写的关系数据库，支持使用 `psql` 连接并执行 SQL。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档](docs/README.md)

## 最近更新

<details>
<summary>更新库存时可以从补货单查数量 · 2026-12-12</summary>

按商品编号查到补货数量后，可以在同一条命令里加到现有库存上。[查看示例](docs/MANUAL.md#merge-with-lookup)

</details>

<details>
<summary>批量入库时可以只处理已确认的商品 · 2026-12-12</summary>

一条命令就能选出已确认的商品，再更新已有商品的库存或登记新商品。[查看示例](docs/MANUAL.md#merge-with-source)

</details>

<details>
<summary>库存函数可以返回更新后的数量 · 2026-12-12</summary>

把商品编号和数量传给函数，就能登记或更新库存，并取回写入后的数量。[查看示例](docs/MANUAL.md#merge-function-parameters)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
