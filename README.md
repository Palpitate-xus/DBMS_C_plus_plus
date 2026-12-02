# DBMS C++

用 C++ 编写的关系型数据库，支持用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档](docs/README.md)

## 最近更新

<details>
<summary>2026-12-02 · 批量新增和修改时，少做重复的索引检查</summary>

如果表没有全文检索等需要额外维护的索引，新增或修改一批记录时，不用每条都去找这类索引。

</details>

<details>
<summary>2026-12-02 · 未设置数据同步时，批量新增少做重复检查</summary>

比如一次新增一批订单，没有设置数据同步时，不用为每笔订单重复确认这一点。

</details>

<details>
<summary>2026-12-01 · 批量修改时，减少重复读取索引设置</summary>

一次修改多条记录时，可以共用已读取的索引设置。修改途中创建索引，也不会把改掉的旧值留在里面。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
