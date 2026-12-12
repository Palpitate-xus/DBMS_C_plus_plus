# DBMS C++

这是一个用 C++ 编写的关系数据库。用 SQL 建表、查数据，也可以通过 `psql` 连接。

[编译和启动](docs/MANUAL.md#1-快速开始) · [第一次建表和查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>函数反复查表时，减少重复工作 · 2026-12-12</summary>

例如，计算多件商品的总价时，数据库可以沿用同一条查询的准备结果，每次按当前商品编号查价格。

</details>

<details>
<summary>批量删除订单时，可以共用检查规则 · 2026-12-11</summary>

一条删除命令处理几十笔订单时，可以反复使用已读入的规则，逐笔判断是否该删。

</details>

<details>
<summary>清理旧订单时，可以保留仍在处理的订单 · 2026-12-11</summary>

给仍在处理的订单加上保护标记即可保留它们。删除结果和归档记录只列出实际删掉的订单。

</details>

[更新详情和历史记录](CHANGELOG.md)
