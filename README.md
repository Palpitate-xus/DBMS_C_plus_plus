# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>按整张包裹清单查订单，可以更快 · 2026-12-11</summary>

如果已经设置了不允许清单重复，查找一张指定清单时，数据库可以直接定位对应的订单，不必逐行比对。重量写成 `1.0` 或 `1.00` 都能查到同一张清单。

</details>

<details>
<summary>保存新清单，不必每次都查整张表 · 2026-12-11</summary>

如果表设置了不允许清单重复，在没有其他写入影响结果时，数据库可以更快确认一张新清单从没出现过。适用条件见更新详情。

</details>

<details>
<summary>发现重复清单更快 · 2026-12-11</summary>

找到可能重复的清单时，数据库先核对那一条。确认内容相同，就直接拒绝写入，不再逐行查找。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
