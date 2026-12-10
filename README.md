# DBMS C++

一个用 C++ 写的数据库。你可以用 SQL 建表、写入和查询数据，也可以用 `psql` 从命令行连接。

## 快速开始

[编译并启动](docs/MANUAL.md#1-快速开始) · [试查两笔订单](docs/MANUAL.md#first-query) · [查看使用文档](docs/README.md)

## 最近更新

<details>
<summary>删掉的字段不会带回旧值 · 2026-12-10</summary>

普通表里可以删掉用不着的字段。以后再加一个同名字段，旧记录里的新字段仍然留空。

</details>

<details>
<summary>加字段不用重填旧数据 · 2026-12-10</summary>

在普通表里，可以给一组已有的数据追加字段。比如加上「发货时间」，旧记录里的这个字段会留空。

</details>

<details>
<summary>可以一次改好多个字段 · 2026-12-10</summary>

还没被表使用的一组字段，可以一次加、删或改类型。有一项出错，就不改任何一项。

</details>

[更新详情与历史记录](CHANGELOG.md)
