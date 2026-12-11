# DBMS C++

一个用 C++ 写的关系数据库。可以用 SQL 建表、写入和查询数据，也可以用 `psql` 连接。

## 快速开始

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [查看使用文档](docs/README.md)

## 最近更新

<details>
<summary>取清单的一项不用拆开整张清单 · 2026-12-11</summary>

查包裹清单里的第一项或最后一项时，数据库只整理要返回的那一项，仍会检查整张清单是否完整。

</details>

<details>
<summary>整数清单可以改用更大的整数 · 2026-12-11</summary>

一列整数清单可以换成容纳更大整数的类型，原来的内容、顺序和空项都保留。如果改回去时有数字放不下，数据不会被改坏。

</details>

<details>
<summary>可以只查列表里一项的内容 · 2026-12-11</summary>

如果一列里存着一张包裹清单，现在可以只查第一个包裹的备注。清单里没有这一项时，结果留空。

</details>

[更新详情与历史记录](CHANGELOG.md)
