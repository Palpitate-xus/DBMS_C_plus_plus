# DBMS C++

一个用 C++ 写的数据库。你可以用 SQL 建表、写入和查询数据，也可以用 `psql` 从命令行连接。

## 快速开始

[编译并启动](docs/MANUAL.md#1-快速开始) · [试查两笔订单](docs/MANUAL.md#first-query) · [查看使用文档](docs/README.md)

## 最近更新

<details>
<summary>存进一列的编号和备注可以分别读回 · 2026-12-10</summary>

把商品编号和备注存在同一列后，查询还能分别取出来。备注里的空格会保留，没填和填了空字符串也不会混在一起。

</details>

<details>
<summary>成组的数据也能按数字大小排序 · 2026-12-10</summary>

即使商品编号和备注放在同一组里，编号 `2` 也排在 `10` 前面。编号相同才比较备注。

</details>

<details>
<summary>查询可以把一组值拆成多列 · 2026-12-10</summary>

可以把已有的商品编号和备注放进查询结果，也可以加上发货状态组成新的一组，不用逐项重写。

</details>

[更新详情与历史记录](CHANGELOG.md)
