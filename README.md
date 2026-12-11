# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、写入和查询数据，也可以用 `psql` 连接。

## 快速开始

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [查看使用文档](docs/README.md)

## 最近更新

<details>
<summary>可以只查列表里一项的内容 · 2026-12-11</summary>

如果一列里存着一张包裹清单，现在可以只查第一个包裹的备注。清单里没有这一项时，结果留空。

</details>

<details>
<summary>一列里的细项也能增删 · 2026-12-11</summary>

如果一列同时保存包裹和收件人信息，现在可以单独在收件人信息里增删字段。旧记录会保留没删掉的内容，新加的字段则留空。

</details>

<details>
<summary>删掉的字段不会带回旧值 · 2026-12-10</summary>

比如删掉地址里的「备注」，再加一个同名的「备注」。旧记录里的新备注会留空，其他内容不变。

</details>

[更新详情与历史记录](CHANGELOG.md)
