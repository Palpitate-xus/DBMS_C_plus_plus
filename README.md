# DBMS C++

一个用 C++ 写的数据库。你可以用 SQL 建表、写入和查询数据，也可以用 `psql` 从命令行连接。

## 快速开始

[编译并启动](docs/MANUAL.md#1-快速开始) · [试查两笔订单](docs/MANUAL.md#first-query) · [查看使用文档](docs/README.md)

## 最近更新

<details>
<summary>多项信息可以一起从文本读入 · 2026-12-10</summary>

把商品编号和备注一起写成 `(7,待发货)`，数据库就能分别读成数字和文字。写错类型时会报错。

</details>

<details>
<summary>可以只改备注，不必重写编号 · 2026-12-10</summary>

把商品编号和备注放在同一列时，现在可以单独改备注，编号保持不变。

</details>

<details>
<summary>存进一列的编号和备注可以分别读回 · 2026-12-10</summary>

把商品编号和备注存在同一列后，查询还能分别取出来。备注里的空格会保留，没填和填了空字符串也不会混在一起。

</details>

[更新详情与历史记录](CHANGELOG.md)
