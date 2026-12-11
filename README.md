# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>保存新清单，不必每次都查整张表 · 2026-12-11</summary>

如果表设置了不允许清单重复，在没有其他写入影响结果时，数据库可以更快确认一张新清单从没出现过。适用条件见更新详情。

</details>

<details>
<summary>发现重复清单更快 · 2026-12-11</summary>

找到可能重复的清单时，数据库先核对那一条。确认内容相同，就直接拒绝写入，不再逐行查找。

</details>

<details>
<summary>清单不能重复时，1.0 和 1.00 算同一个重量 · 2026-12-11</summary>

两张包裹清单如果只差重量的写法，数据库会拒绝存入重复清单。重建用于防止重复的索引时，也会检查旧数据。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
