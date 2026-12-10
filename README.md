# DBMS C++

用 C++ 编写的关系型数据库，支持用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [第一个 SQL 查询](docs/MANUAL.md#first-query) · [文档](docs/README.md)

## 最近更新

<details>
<summary>2026-12-10 · 可以只重建需要修复的那个索引</summary>

一张表有多个索引时，可以按名字重建其中一个。单独重建普通索引时，也不用先备份整个数据库。

</details>

<details>
<summary>2026-12-10 · 写入失败时，不再往损坏的恢复日志里继续写</summary>

如果恢复日志的末尾已经损坏，数据库会保留原来的日志内容，不会假装这笔事务已经正常结束。

</details>

<details>
<summary>2026-12-02 · 批量新增和修改时，少做重复的索引检查</summary>

如果表没有全文检索等需要额外维护的索引，新增或修改一批记录时，不用每条都去找这类索引。

</details>

[查看更新详情和历史记录](CHANGELOG.md)
