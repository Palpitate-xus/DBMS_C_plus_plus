# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，可以直接在终端使用，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>按编号范围汇总时，可以少读数据 · 2026-12-12</summary>

例如，只看编号 500 到 800 之间、金额超过 100 元的订单。数据库可以先找到这段编号里的订单，再计算金额。

</details>

<details>
<summary>按编号查前几条汇总结果更快了 · 2026-12-12</summary>

例如，按唯一的订单编号汇总，只看编号 500 到 800 之间按编号排在最前面的 20 条结果时，数据库可以从 500 附近读起，读够就停。

</details>

<details>
<summary>汇总后可以按是否付款筛选 · 2026-12-12</summary>

例如，按是否付款汇总订单后，可以只显示已付款订单的总金额。

</details>

[更新详情与历史](CHANGELOG.md)
