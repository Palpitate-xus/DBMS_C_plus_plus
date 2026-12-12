# DBMS C++

这是一个用 C++ 编写的关系数据库。用 SQL 建表、查数据，也可以通过 `psql` 连接。

[编译和启动](docs/MANUAL.md#1-快速开始) · [第一次建表和查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>直接调用函数时，能看到准确的转换错误 · 2026-12-12</summary>

例如，函数尝试把 `bad` 写进整数变量时，直接调用它的程序会收到转换错误。这次调用已经写入的记录也会撤销。

</details>

<details>
<summary>事务结束后，查表恢复原来的顺序 · 2026-12-12</summary>

例如，函数临时改去另一个仓库查同名的库存表。事务结束后，查询会恢复原来的查找顺序。

</details>

<details>
<summary>函数反复查表时，减少重复工作 · 2026-12-12</summary>

例如，计算多件商品的总价时，数据库可以沿用同一条查询的准备结果，每次按当前商品编号查价格。

</details>

[更新详情和历史记录](CHANGELOG.md)
