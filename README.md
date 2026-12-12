# DBMS C++

用 C++ 编写的关系数据库。支持用 SQL 建表、写入和查询数据，可以用 PostgreSQL 的 `psql` 客户端连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>从列很多的表里取数据，少做重复检查 · 2026-12-12</summary>

例如，只查商品编号和名称时，数据库在开始读表时就记下这两列的位置。一起读取多个文本列时，每行只检查一次文本的位置。

</details>

<details>
<summary>按商品分组时，可以算出每组的订单总额 · 2026-12-12</summary>

数据库会按每笔订单计算「数量 × 单价」，再按商品加总。计算时可以跳过用不到的长备注。

</details>

<details>
<summary>先算每行金额再求总和，可以一次读完 · 2026-12-12</summary>

例如，查询一张订单表的总金额时，可以边读取订单边算出「数量 × 单价」，并加到总金额里。

</details>

[更新详情与历史记录](CHANGELOG.md)
